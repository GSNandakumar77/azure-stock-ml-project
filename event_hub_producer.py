"""
Event Hub Producer - Real-time Stock Data Streaming
Fetches live stock data from Finnhub API and streams to Azure Event Hubs
"""

import os
import json
import time
import asyncio
from datetime import datetime
from typing import List, Dict
import finnhub
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StockDataProducer:
    """Producer for streaming stock market data to Azure Event Hubs"""
    
    def __init__(self, 
                 finnhub_api_key: str,
                 eventhub_connection_string: str,
                 eventhub_name: str,
                 stock_symbols: List[str]):
        """
        Initialize the stock data producer
        
        Args:
            finnhub_api_key: Finnhub API key
            eventhub_connection_string: Azure Event Hubs connection string
            eventhub_name: Event Hub name
            stock_symbols: List of stock ticker symbols to monitor
        """
        self.finnhub_client = finnhub.Client(api_key=finnhub_api_key)
        self.eventhub_connection_string = eventhub_connection_string
        self.eventhub_name = eventhub_name
        self.stock_symbols = stock_symbols
        self.producer = None
        
    async def initialize_producer(self):
        """Initialize Event Hub producer client"""
        self.producer = EventHubProducerClient.from_connection_string(
            conn_str=self.eventhub_connection_string,
            eventhub_name=self.eventhub_name
        )
        logger.info(f"Event Hub producer initialized for: {self.eventhub_name}")
        
    async def fetch_stock_quote(self, symbol: str) -> Dict:
        """
        Fetch real-time stock quote for a symbol
        
        Args:
            symbol: Stock ticker symbol
            
        Returns:
            Dictionary containing stock quote data
        """
        try:
            quote = self.finnhub_client.quote(symbol)
            
            # Add metadata
            quote_data = {
                'symbol': symbol,
                'current_price': quote.get('c', 0),  # Current price
                'high': quote.get('h', 0),           # High price of the day
                'low': quote.get('l', 0),            # Low price of the day
                'open': quote.get('o', 0),           # Open price of the day
                'previous_close': quote.get('pc', 0), # Previous close price
                'timestamp': quote.get('t', int(time.time())),  # Unix timestamp
                'change': quote.get('c', 0) - quote.get('pc', 0),  # Price change
                'change_percent': ((quote.get('c', 0) - quote.get('pc', 0)) / quote.get('pc', 1)) * 100,
                'ingestion_time': datetime.utcnow().isoformat(),
                'source': 'finnhub'
            }
            
            return quote_data
            
        except Exception as e:
            logger.error(f"Error fetching quote for {symbol}: {str(e)}")
            return None
    
    async def fetch_company_profile(self, symbol: str) -> Dict:
        """
        Fetch company profile (cached, less frequent updates)
        
        Args:
            symbol: Stock ticker symbol
            
        Returns:
            Dictionary containing company profile data
        """
        try:
            profile = self.finnhub_client.company_profile2(symbol=symbol)
            return {
                'symbol': symbol,
                'company_name': profile.get('name', ''),
                'exchange': profile.get('exchange', ''),
                'industry': profile.get('finnhubIndustry', ''),
                'market_cap': profile.get('marketCapitalization', 0),
                'country': profile.get('country', ''),
                'currency': profile.get('currency', 'USD'),
                'ipo_date': profile.get('ipo', ''),
                'fetch_time': datetime.utcnow().isoformat()
            }
        except Exception as e:
            logger.error(f"Error fetching profile for {symbol}: {str(e)}")
            return None
    
    async def send_to_eventhub(self, data: Dict):
        """
        Send stock data to Event Hub
        
        Args:
            data: Stock quote data dictionary
        """
        try:
            # Create event batch
            event_data_batch = await self.producer.create_batch()
            
            # Convert to JSON and create event
            event = EventData(json.dumps(data))
            
            # Add event to batch
            event_data_batch.add(event)
            
            # Send batch
            await self.producer.send_batch(event_data_batch)
            
            logger.info(f"Sent data for {data.get('symbol')} - Price: ${data.get('current_price')}")
            
        except Exception as e:
            logger.error(f"Error sending to Event Hub: {str(e)}")
    
    async def stream_stock_data(self, interval_seconds: int = 5):
        """
        Continuously stream stock data to Event Hub
        
        Args:
            interval_seconds: Seconds between each fetch cycle
        """
        logger.info(f"Starting stock data streaming for symbols: {self.stock_symbols}")
        logger.info(f"Fetch interval: {interval_seconds} seconds")
        
        await self.initialize_producer()
        
        try:
            while True:
                # Fetch and send data for each symbol
                for symbol in self.stock_symbols:
                    quote_data = await self.fetch_stock_quote(symbol)
                    
                    if quote_data:
                        await self.send_to_eventhub(quote_data)
                    
                    # Small delay to avoid rate limiting
                    await asyncio.sleep(0.5)
                
                # Wait before next cycle
                logger.info(f"Completed fetch cycle. Waiting {interval_seconds} seconds...")
                await asyncio.sleep(interval_seconds)
                
        except KeyboardInterrupt:
            logger.info("Stopping producer...")
        except Exception as e:
            logger.error(f"Unexpected error in streaming: {str(e)}")
        finally:
            await self.cleanup()
    
    async def cleanup(self):
        """Close Event Hub producer connection"""
        if self.producer:
            await self.producer.close()
            logger.info("Event Hub producer closed")


async def main():
    """Main function to run the producer"""
    
    # Load configuration from environment variables
    FINNHUB_API_KEY = os.getenv('FINNHUB_API_KEY')
    EVENTHUB_CONNECTION_STRING = os.getenv('EVENTHUB_CONNECTION_STRING')
    EVENTHUB_NAME = os.getenv('EVENTHUB_NAME', 'stock-quotes')
    
    # Stock symbols to monitor (can be loaded from config file)
    STOCK_SYMBOLS = os.getenv('STOCK_SYMBOLS', 'AAPL,MSFT,GOOGL,AMZN,TSLA,META,NVDA,JPM,V,WMT').split(',')
    
    # Validate required environment variables
    if not FINNHUB_API_KEY:
        raise ValueError("FINNHUB_API_KEY environment variable not set")
    if not EVENTHUB_CONNECTION_STRING:
        raise ValueError("EVENTHUB_CONNECTION_STRING environment variable not set")
    
    logger.info("=" * 60)
    logger.info("Azure Event Hub Stock Data Producer")
    logger.info("=" * 60)
    logger.info(f"Event Hub: {EVENTHUB_NAME}")
    logger.info(f"Monitoring {len(STOCK_SYMBOLS)} symbols")
    logger.info("=" * 60)
    
    # Create and run producer
    producer = StockDataProducer(
        finnhub_api_key=FINNHUB_API_KEY,
        eventhub_connection_string=EVENTHUB_CONNECTION_STRING,
        eventhub_name=EVENTHUB_NAME,
        stock_symbols=STOCK_SYMBOLS
    )
    
    # Start streaming (5-second interval to respect API limits)
    await producer.stream_stock_data(interval_seconds=5)


if __name__ == "__main__":
    asyncio.run(main())
