import asyncio
import websockets
import json
import pandas as pd
import ccxt
import os
from collections import deque
from datetime import datetime 

# ==========================================
# ⚙️ BOT CONFIGURATION
# ==========================================
SYMBOL = 'BTCUSDT'
WS_URL = f"wss://stream.binance.com:9443/ws/{SYMBOL.lower()}@trade"
ABSORPTION_THRESHOLD = 50.0 # BTC ප්‍රමාණය (වෙළඳපොළ අනුව වෙනස් කරන්න)
MAX_TRADES_MEMORY = 1000 # මතකයේ තබාගන්නා උපරිම ගනුදෙනු ගණන 

# Binance API Keys (Koyeb Environment Variables හරහා ලබා ගැනීම)
API_KEY = os.getenv('BINANCE_API_KEY')
API_SECRET = os.getenv('BINANCE_API_SECRET')

# CCXT Futures Exchange Setup
exchange = ccxt.binance({
    'apiKey': API_KEY,
    'secret': API_SECRET,
    'options': {'defaultType': 'future'} # Futures Trading සඳහා
}) 

# තත්‍ය කාලීන දත්ත ගබඩා කිරීමට Deque එකක් (Memory බේරා ගැනීමට)
trades_history = deque(maxlen=MAX_TRADES_MEMORY) 

# ==========================================
# 📊 ORDER FLOW ANALYSIS FUNCTIONS
# ========================================== 

def calculate_vwap(df):
    df['Cumulative_Volume'] = df['size'].cumsum()
    df['Cumulative_Price_Volume'] = (df['price'] * df['size']).cumsum()
    df['VWAP'] = df['Cumulative_Price_Volume'] / df['Cumulative_Volume']
    return df 

def log_trade_to_db(signal, price, cvd_value):
    # Firebase හෝ Database එකට දත්ත යැවීමට මෙතැන සකසන්න
    db_record = {
        "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        "price": price,
        "signal": signal,
        "cvd_value": cvd_value
    }
    print(f"🗂️ Trade Logged: {signal} at {price} (CVD: {cvd_value})") 

def execute_trade(signal, current_price, poc_price):
    try:
        order_size = 0.001 # මිලදී ගන්නා/විකුණන ප්‍රමාණය (BTC) 

        if signal == 'BUY':
            stop_loss = poc_price - 10.0 # ටික් ගණන/මිල වෙනස
            take_profit = current_price + (current_price - stop_loss) * 2 
            print(f"🚀 Executing BUY Order... Entry: {current_price} | SL: {stop_loss} | TP: {take_profit}")
            # සැබෑ Order එකක් දැමීමට පහත කේතය Un-comment කරන්න:
            # exchange.create_market_buy_order(SYMBOL, order_size) 

        elif signal == 'SELL':
            stop_loss = poc_price + 10.0
            take_profit = current_price - (stop_loss - current_price) * 2 
            print(f"🔻 Executing SELL Order... Entry: {current_price} | SL: {stop_loss} | TP: {take_profit}")
            # සැබෑ Order එකක් දැමීමට පහත කේතය Un-comment කරන්න:
            # exchange.create_market_sell_order(SYMBOL, order_size) 
            
    except Exception as e:
        print(f"❌ Order Execution Failed: {e}") 

def analyze_order_flow():
    if len(trades_history) < 100:
        return # ප්‍රමාණවත් දත්ත ලැබෙන තුරු සිටින්න 

    # Deque එක DataFrame එකක් බවට පත් කිරීම
    df = pd.DataFrame(list(trades_history)) 

    # 1. Aggressive Buy සහ Sell වෙන් කිරීම
    df['Buy_Vol'] = df.apply(lambda row: row['size'] if row['side'] == 'buy' else 0, axis=1)
    df['Sell_Vol'] = df.apply(lambda row: row['size'] if row['side'] == 'sell' else 0, axis=1) 

    # 2. Delta සහ CVD ගණනය කිරීම
    df['Delta'] = df['Buy_Vol'] - df['Sell_Vol']
    df['CVD'] = df['Delta'].cumsum() 

    # 3. VWAP ගණනය කිරීම
    df = calculate_vwap(df) 

    # 4. Point of Control (POC) සෙවීම
    volume_profile = df.groupby('price')['size'].sum().reset_index()
    volume_profile.rename(columns={'size': 'Total_Volume'}, inplace=True)
    poc_index = volume_profile['Total_Volume'].idxmax()
    poc_price = float(volume_profile.loc[poc_index, 'price']) 

    # වර්තමාන තත්ත්වයන්
    current_price = float(df['price'].iloc[-1])
    current_cvd = float(df['CVD'].iloc[-1]) 

    # 5. CVD Divergence හඳුනාගැනීම (Buying Absorption)
    price_trend_up = current_price > df['price'].iloc[0]
    cvd_trend_down = current_cvd < df['CVD'].iloc[0] 

    if price_trend_up and cvd_trend_down:
        print("\n⚠️ Buying Absorption Detected: Possible Reversal (Sell Signal)")
        execute_trade('SELL', current_price, poc_price)
        log_trade_to_db('SELL', current_price, current_cvd)
        trades_history.clear() # Trade එකක් ගත් පසු දත්ත clear කිරීම
        return 

    # 6. Iceberg Orders හඳුනාගැනීම
    price_subset = df[df['price'] == current_price]
    total_buy_vol_at_price = price_subset['Buy_Vol'].sum() 

    # මිලෙහි වෙනස ඉතා කුඩා නම් (Flat trend)
    price_trend_is_flat = abs(current_price - df['price'].iloc[-10]) < 2.0 

    if total_buy_vol_at_price > ABSORPTION_THRESHOLD and price_trend_is_flat:
        print("\n🧊 Iceberg Sell Order Detected! Aggressive buyers are being absorbed.")
        execute_trade('SELL', current_price, poc_price)
        log_trade_to_db('SELL', current_price, current_cvd)
        trades_history.clear() 

# ==========================================
# 📡 LIVE WEBSOCKET CONNECTION
# ========================================== 

async def listen_to_trades():
    async with websockets.connect(WS_URL) as websocket:
        print(f"✅ Connected to Binance WebSocket: {SYMBOL}") 
        
        while True:
            try:
                message = await websocket.recv()
                trade_data = json.loads(message) 

                # දත්ත අදාළ විචල්‍යයන්ට වෙන් කර ගැනීම
                trade_timestamp = datetime.fromtimestamp(trade_data['T'] / 1000)
                price = float(trade_data['p'])
                quantity = float(trade_data['q'])
                is_buyer_maker = trade_data['m'] 

                side = 'sell' if is_buyer_maker else 'buy' 

                # Dictionay එකක් ලෙස Deque එකට එක් කිරීම
                trades_history.append({
                    'timestamp': trade_timestamp,
                    'price': price,
                    'size': quantity,
                    'side': side
                }) 

                # සෑම ගනුදෙනුවකදීම Order Flow එක විශ්ලේෂණය කිරීම
                analyze_order_flow() 

            except Exception as e:
                print(f"❌ Error receiving data: {e}")
                await asyncio.sleep(2) # Error එකක් ආවොත් තත්පර 2ක් රැඳී සිටින්න 

if __name__ == "__main__":
    print("🚀 Starting Binance Order Flow Bot...")
    # අසමමුහුර්ත (Asynchronous) ක්‍රියාවලිය ආරම්භ කිරීම
    asyncio.run(listen_to_trades())
