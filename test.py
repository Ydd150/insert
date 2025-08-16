import clickhouse_connect
import os
from concurrent import futures
from tqdm import tqdm
import logging
import json
import threading
from logging.handlers import TimedRotatingFileHandler

thread_local = threading.local()

# 创建日志目录（如果不存在）
log_dir = os.path.join(os.path.dirname(__file__), 'logs')
os.makedirs(log_dir, exist_ok=True)

log_file = os.path.join(log_dir, 'out.log')
# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        TimedRotatingFileHandler(log_file, when='midnight', backupCount=5),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ClickHouse 连接配置
# CH_CONFIG = {
#     'host': 'localhost',
#     'port': 8123,
#     'username': 'admin',
#     'password': '123456',
#     'database': 'test'
# }

def parse_json(file_path = 'client.json'):
    with open(file_path, 'r') as f:
        context = json.load(f)
    return context

def init_client(config):
    """创建 ClickHouse 连接"""
    if not hasattr(thread_local, 'client'):
        thread_local.client = clickhouse_connect.get_client(**config)
        logger.info(f'Created new connection for thread {threading.get_ident()}')
    return thread_local.client

def process_symbol(symbol, path, config):
    client = init_client(config)

    file_path = f'{path}/{symbol}/*.parquet'
    sql = """ INSERT INTO test.test
    (
        Symbol,
        TradingDate, 
        TradingTime,
        PreClosePrice,
        OpenPrice,
        HighPrice,
        LowPrice,
        LastPrice,
        TotalNo,
        TradeNo,
        TotalVolume,
        TradeVolume,
        TotalAmount,
        TradeAmount,
        PERatio1,
        PERatio2,
        TotalSellOrderVolume,
        WtAvgSellPrice,
        SellLevelNo,
        SellPrice,
        SellVolume,
        TotalBuyOrderVolume,
        WtAvgBuyPrice,
        BuyLevelNo,
        BuyPrice,
        BuyVolume,
        UNIX,
        Market,
        PriceUpLimit,
        PriceDownLimit,
        PriceUpdown1,
        PriceUpdown2,
        ClosePrice,
        SecurityPhaseTag,
        NAV,
        IOPV,
        PremiumRate,
        TotalBuyOrderNo,
        TotalSellOrderNo,
        SymbolSource,
        SecurityID
    )
    SELECT
        Symbol,
        toDate(parseDateTimeBestEffort(toString(TradingDate))) AS TradingDate,
        TradingTime,
        PreClosePrice,
        OpenPrice,
        HighPrice,
        LowPrice,
        LastPrice,
        TotalNo,
        TradeNo,
        TotalVolume,
        TradeVolume,
        TotalAmount,
        TradeAmount,
        PERatio1,
        PERatio2,
        TotalSellOrderVolume,
        WtAvgSellPrice,
        SellLevelNo,
        array(SellPrice01,SellPrice02,SellPrice03,SellPrice04,SellPrice05,SellPrice06,SellPrice07,SellPrice08,SellPrice09,SellPrice10) as SellPrice,
        array(SellVolume01,SellVolume02,SellVolume03,SellVolume04,SellVolume05,SellVolume06,SellVolume07,SellVolume08,SellVolume09,SellVolume10) as SellVolume,
        TotalBuyOrderVolume,
        WtAvgBuyPrice,
        BuyLevelNo,
        array(BuyPrice01,BuyPrice02,BuyPrice03,BuyPrice04,BuyPrice05,BuyPrice06,BuyPrice07,BuyPrice08,BuyPrice09,BuyPrice10) as BuyPrice,
        array(BuyVolume01,BuyVolume02,BuyVolume03,BuyVolume04,BuyVolume05,BuyVolume06,BuyVolume07,BuyVolume08,BuyVolume09,BuyVolume10) as BuyVolume,
        UNIX,
        Market,
        PriceUpLimit,
        PriceDownLimit,
        PriceUpdown1,
        PriceUpdown2,
        ClosePrice,
        SecurityPhaseTag,
        NAV,
        IOPV,
        PremiumRate,
        array(TotalBuyOrderNo01,TotalBuyOrderNo02,TotalBuyOrderNo03,TotalBuyOrderNo04,TotalBuyOrderNo05,TotalBuyOrderNo06,TotalBuyOrderNo07,TotalBuyOrderNo08,TotalBuyOrderNo09,TotalBuyOrderNo10) as TotalBuyOrderNo,
        array(TotalSellOrderNo01,TotalSellOrderNo02,TotalSellOrderNo03,TotalSellOrderNo04,TotalSellOrderNo05,TotalSellOrderNo06,TotalSellOrderNo07,TotalSellOrderNo08,TotalSellOrderNo09,TotalSellOrderNo10) as TotalSellOrderNo,
        SymbolSource,
        SecurityID
    FROM file('{file_path}', Parquet)
    SETTINGS 
        max_execution_time = 0,
        receive_timeout = 0 """
    # with open(f'./create/taq_sz', 'r', encoding='utf-8') as f:
    #     sql = f.read()
    sql = sql.format(
        file_path = file_path.replace("'", "\\'")
    )
    try:
        client.command(sql)
    except Exception as e:
        logger.info(f'{symbol} executor failed : {e}')

if __name__ == '__main__':
    path = '/mnt/nfs_117_data/DataBase/TAQ/STOCK'
    symbol_list = ['000001.SZ', '000002.SZ','000004.SZ','000005.SZ','000007.SZ','000009.SZ']

    config = parse_json()
    import time
    start = time.time()
    with tqdm(total=len(symbol_list)) as pbar:
        with futures.ThreadPoolExecutor(max_workers=2) as executor:
            to_do = {}
            for symbol in symbol_list:
                future = executor.submit(process_symbol, symbol, path, config)
                future.add_done_callback(lambda _:pbar.update())
                to_do[future] = symbol
            for future in futures.as_completed(to_do):
                try:
                    _ = future.result()
                except Exception as e:
                    logger.info(f'{to_do[future]} error: {e}')
    end = time.time()
    print(end - start)