"""
Quotex Trading Signal Bot
Provides next candle direction signals (UP/DOWN) for OTC markets
"""

import asyncio
import os
from datetime import datetime
from dotenv import load_dotenv
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes
import pandas as pd
import aiohttp
import ta

# Load environment variables
load_dotenv()

# Available Markets - OTC and Real
OTC_MARKETS = {
    # Major Forex OTC
    'EUR/USD (OTC)': {'symbol': 'EUR/USD', 'display': 'EUR/USD (OTC)'},
    'GBP/USD (OTC)': {'symbol': 'GBP/USD', 'display': 'GBP/USD (OTC)'},
    'USD/JPY (OTC)': {'symbol': 'USD/JPY', 'display': 'USD/JPY (OTC)'},
    'AUD/USD (OTC)': {'symbol': 'AUD/USD', 'display': 'AUD/USD (OTC)'},
    'USD/CAD (OTC)': {'symbol': 'USD/CAD', 'display': 'USD/CAD (OTC)'},
    'USD/CHF (OTC)': {'symbol': 'USD/CHF', 'display': 'USD/CHF (OTC)'},
    'NZD/USD (OTC)': {'symbol': 'NZD/USD', 'display': 'NZD/USD (OTC)'},
    
    # Cross Pairs OTC
    'EUR/GBP (OTC)': {'symbol': 'EUR/GBP', 'display': 'EUR/GBP (OTC)'},
    'EUR/JPY (OTC)': {'symbol': 'EUR/JPY', 'display': 'EUR/JPY (OTC)'},
    'EUR/AUD (OTC)': {'symbol': 'EUR/AUD', 'display': 'EUR/AUD (OTC)'},
    'EUR/CAD (OTC)': {'symbol': 'EUR/CAD', 'display': 'EUR/CAD (OTC)'},
    'EUR/CHF (OTC)': {'symbol': 'EUR/CHF', 'display': 'EUR/CHF (OTC)'},
    'GBP/JPY (OTC)': {'symbol': 'GBP/JPY', 'display': 'GBP/JPY (OTC)'},
    'GBP/AUD (OTC)': {'symbol': 'GBP/AUD', 'display': 'GBP/AUD (OTC)'},
    'GBP/CAD (OTC)': {'symbol': 'GBP/CAD', 'display': 'GBP/CAD (OTC)'},
    'GBP/CHF (OTC)': {'symbol': 'GBP/CHF', 'display': 'GBP/CHF (OTC)'},
    'AUD/JPY (OTC)': {'symbol': 'AUD/JPY', 'display': 'AUD/JPY (OTC)'},
    'AUD/CAD (OTC)': {'symbol': 'AUD/CAD', 'display': 'AUD/CAD (OTC)'},
    'CAD/JPY (OTC)': {'symbol': 'CAD/JPY', 'display': 'CAD/JPY (OTC)'},
    'NZD/JPY (OTC)': {'symbol': 'NZD/JPY', 'display': 'NZD/JPY (OTC)'},
    
    # Crypto OTC
    'BTC/USD (OTC)': {'symbol': 'BTC/USD', 'display': 'BTC/USD (OTC)'},
    'ETH/USD (OTC)': {'symbol': 'ETH/USD', 'display': 'ETH/USD (OTC)'},
    'LTC/USD (OTC)': {'symbol': 'LTC/USD', 'display': 'LTC/USD (OTC)'},
    'XRP/USD (OTC)': {'symbol': 'XRP/USD', 'display': 'XRP/USD (OTC)'},
    
    # Real Markets (non-OTC)
    'EUR/USD': {'symbol': 'EUR/USD', 'display': 'EUR/USD'},
    'GBP/USD': {'symbol': 'GBP/USD', 'display': 'GBP/USD'},
    'USD/JPY': {'symbol': 'USD/JPY', 'display': 'USD/JPY'},
    'AUD/USD': {'symbol': 'AUD/USD', 'display': 'AUD/USD'},
    'USD/CAD': {'symbol': 'USD/CAD', 'display': 'USD/CAD'},
    'NZD/USD': {'symbol': 'NZD/USD', 'display': 'NZD/USD'},
    'EUR/GBP': {'symbol': 'EUR/GBP', 'display': 'EUR/GBP'},
    'EUR/JPY': {'symbol': 'EUR/JPY', 'display': 'EUR/JPY'},
    'GBP/JPY': {'symbol': 'GBP/JPY', 'display': 'GBP/JPY'},
    
    # Stocks (Real)
    'AAPL': {'symbol': 'AAPL', 'display': 'Apple (AAPL)'},
    'GOOGL': {'symbol': 'GOOGL', 'display': 'Google (GOOGL)'},
    'MSFT': {'symbol': 'MSFT', 'display': 'Microsoft (MSFT)'},
    'TSLA': {'symbol': 'TSLA', 'display': 'Tesla (TSLA)'},
    'AMZN': {'symbol': 'AMZN', 'display': 'Amazon (AMZN)'},
    'META': {'symbol': 'META', 'display': 'Meta (META)'},
    'NVDA': {'symbol': 'NVDA', 'display': 'Nvidia (NVDA)'},
    
    # Indices (Real)
    'SPX': {'symbol': 'SPX', 'display': 'S&P 500 (SPX)'},
    'DJI': {'symbol': 'DJI', 'display': 'Dow Jones (DJI)'},
    'IXIC': {'symbol': 'IXIC', 'display': 'NASDAQ (IXIC)'},
}

# Available Timeframes
TIMEFRAMES = {
    '1 Minute': '1min',
    '5 Minutes': '5min',
    '15 Minutes': '15min',
    '30 Minutes': '30min',
    '1 Hour': '1h'
}

# User sessions to store selections
user_sessions = {}


class SignalGenerator:
    """Generate trading signals based on technical indicators"""
    
    @staticmethod
    async def fetch_market_data(symbol, interval='1min', limit=100):
        """Fetch real-time market data from Twelve Data API"""
        api_key = os.getenv('TWELVE_DATA_API_KEY')
        
        if not api_key:
            raise ValueError("TWELVE_DATA_API_KEY not set in .env file")
        
        url = "https://api.twelvedata.com/time_series"
        params = {
            'symbol': symbol,
            'interval': interval,
            'apikey': api_key,
            'outputsize': limit,
            'format': 'JSON'
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params) as response:
                    if response.status != 200:
                        raise Exception(f"API Error: {response.status}")
                    
                    data = await response.json()
                    
                    if 'values' not in data:
                        raise Exception(f"API Error: {data.get('message', 'Unknown error')}")
                    
                    # Convert to DataFrame
                    df = pd.DataFrame(data['values'])
                    df['close'] = pd.to_numeric(df['close'])
                    df['high'] = pd.to_numeric(df['high'])
                    df['low'] = pd.to_numeric(df['low'])
                    df['open'] = pd.to_numeric(df['open'])
                    
                    # Volume is optional (not all markets provide it)
                    if 'volume' in df.columns:
                        df['volume'] = pd.to_numeric(df['volume'])
                    
                    # Reverse to get chronological order
                    df = df.iloc[::-1].reset_index(drop=True)
                    
                    return df
                    
        except Exception as e:
            raise Exception(f"Failed to fetch data: {str(e)}")
    
    @staticmethod
    def calculate_indicators(df):
        """Calculate technical indicators"""
        
        # RSI (Relative Strength Index)
        df['rsi'] = ta.momentum.RSIIndicator(
            close=df['close'], 
            window=14
        ).rsi()
        
        # EMA (Exponential Moving Average) - 9 and 21 period
        df['ema_9'] = ta.trend.EMAIndicator(
            close=df['close'], 
            window=9
        ).ema_indicator()
        
        df['ema_21'] = ta.trend.EMAIndicator(
            close=df['close'], 
            window=21
        ).ema_indicator()
        
        # MACD
        macd = ta.trend.MACD(
            close=df['close'],
            window_slow=26,
            window_fast=12,
            window_sign=9
        )
        df['macd'] = macd.macd()
        df['macd_signal'] = macd.macd_signal()
        df['macd_diff'] = macd.macd_diff()
        
        # Bollinger Bands
        bollinger = ta.volatility.BollingerBands(
            close=df['close'],
            window=20,
            window_dev=2
        )
        df['bb_upper'] = bollinger.bollinger_hband()
        df['bb_lower'] = bollinger.bollinger_lband()
        df['bb_middle'] = bollinger.bollinger_mavg()
        
        # Stochastic Oscillator
        stoch = ta.momentum.StochasticOscillator(
            high=df['high'],
            low=df['low'],
            close=df['close'],
            window=14,
            smooth_window=3
        )
        df['stoch_k'] = stoch.stoch()
        df['stoch_d'] = stoch.stoch_signal()
        
        return df
    
    @staticmethod
    def generate_signal(df):
        """
        Generate trading signal for next candle
        Returns: (direction, confidence, details)
        """
        
        if len(df) < 30:
            return None, 0, {}
        
        # Get latest values
        latest = df.iloc[-1]
        prev = df.iloc[-2]
        
        signal = None
        confidence_score = 0
        reasons = []
        
        bullish_signals = 0
        bearish_signals = 0
        
        # 1. EMA Crossover
        if latest['ema_9'] > latest['ema_21']:
            bullish_signals += 1
            if prev['ema_9'] <= prev['ema_21']:
                bullish_signals += 2
                reasons.append("EMA Bullish Crossover")
                confidence_score += 25
        
        if latest['ema_9'] < latest['ema_21']:
            bearish_signals += 1
            if prev['ema_9'] >= prev['ema_21']:
                bearish_signals += 2
                reasons.append("EMA Bearish Crossover")
                confidence_score += 25
        
        # 2. RSI Analysis
        if latest['rsi'] < 30:
            bullish_signals += 2
            reasons.append("RSI Oversold")
            confidence_score += 20
        elif latest['rsi'] > 70:
            bearish_signals += 2
            reasons.append("RSI Overbought")
            confidence_score += 20
        elif 40 < latest['rsi'] < 60:
            if latest['rsi'] > prev['rsi']:
                bullish_signals += 1
                confidence_score += 10
            else:
                bearish_signals += 1
                confidence_score += 10
        
        # 3. MACD Analysis
        if latest['macd_diff'] > 0:
            bullish_signals += 1
            if prev['macd_diff'] <= 0:
                bullish_signals += 1
                reasons.append("MACD Bullish Cross")
                confidence_score += 20
        else:
            bearish_signals += 1
            if prev['macd_diff'] >= 0:
                bearish_signals += 1
                reasons.append("MACD Bearish Cross")
                confidence_score += 20
        
        # 4. Bollinger Bands
        if latest['close'] < latest['bb_lower']:
            bullish_signals += 2
            reasons.append("Price Below Lower BB")
            confidence_score += 15
        elif latest['close'] > latest['bb_upper']:
            bearish_signals += 2
            reasons.append("Price Above Upper BB")
            confidence_score += 15
        elif latest['close'] > latest['bb_middle']:
            bullish_signals += 1
        else:
            bearish_signals += 1
        
        # 5. Stochastic
        if latest['stoch_k'] < 20:
            bullish_signals += 1
            reasons.append("Stochastic Oversold")
            confidence_score += 10
        elif latest['stoch_k'] > 80:
            bearish_signals += 1
            reasons.append("Stochastic Overbought")
            confidence_score += 10
        
        # 6. Price Action
        if latest['close'] > latest['open']:
            bullish_signals += 1
        else:
            bearish_signals += 1
        
        # Determine signal (more sensitive)
        if bullish_signals > bearish_signals:
            signal = 'UP'
        elif bearish_signals > bullish_signals:
            signal = 'DOWN'
        
        confidence = min(confidence_score, 95)
        
        details = {
            'price': latest['close'],
            'rsi': latest['rsi'],
            'macd': latest['macd_diff'],
            'ema_9': latest['ema_9'],
            'ema_21': latest['ema_21'],
            'stoch': latest['stoch_k'],
            'reasons': reasons,
            'bullish_count': bullish_signals,
            'bearish_count': bearish_signals
        }
        
        return signal, confidence, details


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle /start command"""
    user_id = update.effective_user.id
    user_sessions[user_id] = {'market': None, 'market_display': None, 'timeframe': '1min'}
    
    welcome_message = """
🤖 *Welcome to Quotex Signal Bot!*

This bot provides trading signals for OTC markets.

*Available Commands:*
/market - Select OTC market
/timeframe - Select timeframe
/signal - Get trading signal
/help - Show help

⚠️ *RISK WARNING:*
Trading involves significant risk. Use signals for educational purposes only!

Start by selecting a market with /market
    """
    
    await update.message.reply_text(welcome_message, parse_mode='Markdown')


async def select_market(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle /market command"""
    keyboard = []
    market_items = list(OTC_MARKETS.items())
    
    for i in range(0, len(market_items), 2):
        row = []
        for j in range(2):
            if i + j < len(market_items):
                name, data = market_items[i + j]
                row.append(InlineKeyboardButton(name, callback_data=f"market_{name}"))
        keyboard.append(row)
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text("📊 *Select Market:*", reply_markup=reply_markup, parse_mode='Markdown')


async def select_timeframe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle /timeframe command"""
    keyboard = []
    for name, value in TIMEFRAMES.items():
        keyboard.append([InlineKeyboardButton(name, callback_data=f"time_{value}")])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text("⏰ *Select Timeframe:*", reply_markup=reply_markup, parse_mode='Markdown')


async def button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle button callbacks"""
    query = update.callback_query
    await query.answer()
    
    user_id = update.effective_user.id
    
    if user_id not in user_sessions:
        user_sessions[user_id] = {'market': None, 'market_display': None, 'timeframe': '1min'}
    
    data = query.data
    
    if data.startswith('market_'):
        market_name = data.replace('market_', '')
        if market_name in OTC_MARKETS:
            market_data = OTC_MARKETS[market_name]
            user_sessions[user_id]['market'] = market_data['symbol']
            user_sessions[user_id]['market_display'] = market_data['display']
            await query.edit_message_text(f"✅ Market selected: *{market_data['display']}*\n\nUse /signal to get signal!", parse_mode='Markdown')
    
    elif data.startswith('time_'):
        timeframe = data.replace('time_', '')
        user_sessions[user_id]['timeframe'] = timeframe
        timeframe_name = [k for k, v in TIMEFRAMES.items() if v == timeframe][0]
        await query.edit_message_text(f"✅ Timeframe: *{timeframe_name}*\n\nUse /signal!", parse_mode='Markdown')


async def get_signal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Generate and send trading signal"""
    user_id = update.effective_user.id
    
    if user_id not in user_sessions or not user_sessions[user_id].get('market'):
        await update.message.reply_text("⚠️ Select market first: /market")
        return
    
    market = user_sessions[user_id]['market']
    market_display = user_sessions[user_id].get('market_display', market)
    timeframe = user_sessions[user_id].get('timeframe', '1min')
    
    processing_msg = await update.message.reply_text("🔄 Analyzing...")
    
    try:
        signal_gen = SignalGenerator()
        df = await signal_gen.fetch_market_data(market, timeframe, 100)
        df = signal_gen.calculate_indicators(df)
        direction, confidence, details = signal_gen.generate_signal(df)
        
        timeframe_name = [k for k, v in TIMEFRAMES.items() if v == timeframe][0]
        
        if direction and confidence >= 40:
            emoji = "🟢" if direction == "UP" else "🔴"
            arrow = "⬆️" if direction == "UP" else "⬇️"
            
            message = f"""
{emoji} *SIGNAL ALERT* {emoji}

*Market:* {market_display}
*Timeframe:* {timeframe_name}
*Direction:* *{direction}* {arrow}

*Confidence:* {confidence}%
{'🔥' * (confidence // 20)}

*Price:* {details['price']:.5f}

*Indicators:*
• RSI: {details['rsi']:.2f}
• MACD: {details['macd']:.5f}
• EMA 9: {details['ema_9']:.5f}
• EMA 21: {details['ema_21']:.5f}

*Reasons:*
{chr(10).join(['• ' + r for r in details['reasons'][:5]])}

⚠️ *Trade at your own risk!*
            """
        elif direction:
            # Show weak signal with details
            emoji = "⚠️"
            arrow = "⬆️" if direction == "UP" else "⬇️"
            message = f"""
{emoji} *WEAK SIGNAL*

*Market:* {market_display}
*Direction:* {direction} {arrow}
*Confidence:* {confidence}%

*Price:* {details['price']:.5f}
*RSI:* {details['rsi']:.2f}

Signal is below recommended threshold.
Consider waiting for stronger signal (60%+).
            """
        else:
            # Format RSI properly
            rsi_value = f"{details['rsi']:.2f}" if 'rsi' in details and details['rsi'] else 'N/A'
            price_value = f"{details['price']:.5f}" if 'price' in details and details['price'] else 'N/A'
            
            message = f"""
⚠️ *NO CLEAR SIGNAL*

*Market:* {market_display}
*Price:* {price_value}
*RSI:* {rsi_value}

Market is indecisive. 
Indicators: Bullish {details.get('bullish_count', 0)} | Bearish {details.get('bearish_count', 0)}

Try different timeframe or wait a few minutes.
            """
        
        await processing_msg.delete()
        await update.message.reply_text(message, parse_mode='Markdown')
        
    except Exception as e:
        await processing_msg.delete()
        await update.message.reply_text(f"❌ Error: {str(e)}")


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle /help command"""
    help_text = """
🤖 *Quotex Signal Bot*

*Commands:*
/market - Select market
/timeframe - Select timeframe
/signal - Get signal

*How to Use:*
1️⃣ /market - Choose OTC pair
2️⃣ /timeframe - Choose time
3️⃣ /signal - Get direction

🟢 UP = Next candle goes up
🔴 DOWN = Next candle goes down

⚠️ Signals are educational only!
    """
    await update.message.reply_text(help_text, parse_mode='Markdown')


def main():
    """Start the bot"""
    token = os.getenv('TELEGRAM_BOT_TOKEN')
    
    if not token:
        print("❌ ERROR: Add TELEGRAM_BOT_TOKEN to .env file")
        return
    
    application = Application.builder().token(token).build()
    
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("market", select_market))
    application.add_handler(CommandHandler("timeframe", select_timeframe))
    application.add_handler(CommandHandler("signal", get_signal))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CallbackQueryHandler(button_callback))
    
    print("🤖 Bot starting...")
    print("✅ Bot running! Press Ctrl+C to stop.")
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == '__main__':
    main()