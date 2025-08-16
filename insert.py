from sys import maxsize
import clickhouse_connect
import os
from concurrent import futures
from tqdm import tqdm
import logging
import json
import threading
from logging.handlers import TimedRotatingFileHandler
import urllib3
import datetime as dt

# urllib3.util.connection.DEFAULT_MAX_POOL_SIZE: int = 50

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

def parse_json(file_path = 'client.json'):
    with open(file_path, 'r') as f:
        context = json.load(f)
    return context

class Insert(object):
    def __init__(self, fpath: str, sql_path: str, thread_num: int, data_type: str, mode: str, config: dict, begin_date: str = dt.datetime.today().strftime('%Y%m%d'), end_date: str = '') -> None:
        ''' config 连接clickhouse参数
        # self.host: str = host
        # self.port: int = port
        # self.username: str = username
        # self.password: str = password
        # self.database: str = database

        fpath: 为clickhouse File 可以访问的本地的地址
        sql_path: 为存储insert sql语句的基本模板
        thread_num: 线程数
        data_type: 数据类型 ORDER, TRADE, TAQ
        mode: STOCK or Date 两种插入模式
                STOCK: sql_path 指向具体 order_sh,order_sz
                Date:  sql_path 指向类型 order, taq, trade
        begin_date: 起始日期
        end_date:截止日期
        '''
        # self.host: str = host
        # self.port: int = port
        # self.username: str = username
        # self.password: str = password
        # self.database: str = database
        self.config: dict = config
        self.fpath: str = fpath
        
        self.thread_num = thread_num
        self.data_type = data_type.upper()
        
        
        # self.symbol_list: list= []
        # self.thread_local: object = thread_local
        if mode.upper() == 'STOCK':
            self.mode = 'STOCK'
            self.sql_path: str = sql_path 
            self.insert_symbol()
        elif mode.capitalize() == 'Date':
            self.mode = 'Date'
            if sql_path[-3] == '_':
                self.sql_path = sql_path[:-3]
            self.stock_type_dict: dict = {
                f'{self.sql_path}_sh': ['stock_6'],
                f'{self.sql_path}_sz': ['stock_0', 'stock_3']
            }
            date_list = self.get_date_list(begin_date, end_date)
            self.insert_date(date_list)
        else:
            logger.error(f'unknown mode, {mode = }')
            raise AttributeError(f"unknown mode, {mode = }")
        
    def init_client(self):
        """
            创建 并 复用 ClickHouse 连接
            加载sql模板
        """
        if not hasattr(thread_local, 'client'):
            thread_local.client = clickhouse_connect.get_client(**self.config, pool_mgr=urllib3.PoolManager(maxsize=100))
            logger.info(f'Created new connection for thread {threading.get_ident()}')
        if not hasattr(thread_local, 'sql_template'):
            thread_local.sql_template = self.load_sql_template()
        return thread_local.client, thread_local.sql_template

    def get_symbol_list(self) -> list:
        """ 获取股票列表"""
        if self.sql_path[-2:] == 'sh':
            return sorted([i for i in os.listdir(f'{self.fpath}/{self.data_type}/{self.mode}') if i[-3:] == '.SH'])
        elif self.sql_path[-2:] == 'sz':
            return sorted([i for i in os.listdir(f'{self.fpath}/{self.data_type}/{self.mode}') if i[-3:] == '.SZ'])
        else:
            logger.error(f'{self.sql_path} not an available path')
            return []
    
    def get_date_list(self, begin_date, end_date) -> list:
        """ 获取日期列表"""
        possible_date = sorted([i for i in os.listdir(f'{self.fpath}/{self.data_type}/{self.mode}') if i >= begin_date])
        if len(possible_date) == 0:
            logger.error(f"begin_data input error, {begin_date = }")
            raise AttributeError(f"begin_data input error, {begin_date = }")
        if (len(end_date) == 8 and int(end_date) >= int(begin_date)):
            date_list = sorted([i for i in possible_date if i <= end_date])
            # date_list = sorted([i for i in os.listdir(f'{original_csv_dir}') if i >= begin_date and i <= end_date])
        elif len(end_date) == 8 and int(end_date) < int(begin_date):
            logger.error(f'end_data < begin_data, {end_date = } < {begin_date = }')
            raise AttributeError(f'end_data < begin_data, {end_date = } < {begin_date = }')
            # date_list = sorted([i for i in os.listdir(f'{original_csv_dir}') if i >= end_date and i <= begin_date])
        elif end_date != '' and (int(end_date) <= len(possible_date)):
            date_list = possible_date[:end_date]
        elif end_date != '' and int(end_date) > len(possible_date):
            logger.error(f'end_date Out of Range!!! {end_date = }')
            raise AttributeError(f"end_date Out of Range!!! {end_date = }")
        elif end_date == 'util':
            date_list = possible_date
        elif end_date == '':
            date_list = [begin_date]
        
        return date_list

    def load_sql_template(self) -> dict:
        """ 加载插入sql语句模板"""
        if self.mode == 'STOCK':
            if not os.path.exists(self.sql_path):
                logger.error(f'SQL template file not found: {self.sql_path}')
                raise FileNotFoundError(f"SQL template file not found: {self.sql_path}")
            
            with open(self.sql_path, 'r', encoding='utf-8') as f:
                return {self.sql_path: f.read()} 
        else:
            dic: dict = {}
            for key in self.stock_type_dict:
                if not os.path.exists(key):
                    logger.error(f'SQL template file not found: {key}')
                    raise FileNotFoundError(f"SQL template file not found: {key}")
                with open(key, 'r', encoding='utf-8') as f:
                    dic[key] = f.read()
            return dic

    def insert_single_symbol(self, symbol):
        """ 插入单只股票"""
        client, sql_template = self.init_client()
        f_path = f'{self.fpath}/{self.data_type}/{self.mode}/{symbol}/*.parquet'
        sql = sql_template[self.sql_path].format(
            file_path = f_path.replace("'", "\\'")
        )
        try:
            client.command(sql)
        except Exception as e:
            logger.error(f'{symbol} executor failed: {e}')

    def close_connection(self):
        """ 回收连接池"""
        if hasattr(thread_local, 'client'):
            try:
                thread_local.client.close()
                logger.info(f"Closed connection for thread {threading.get_ident()}")
            except Exception as e:
                logger.error(f"Error closing connection: {e}")
            finally:
                del thread_local.client

    def insert_symbol(self) -> None:
        """ 多线程股票插入"""
        symbol_list = self.get_symbol_list()
        # symbol_list = symbol_list[:30]
        symbol_list = ['000001.SZ', '000002.SZ','000004.SZ','000005.SZ','000007.SZ','000009.SZ']
        if len(symbol_list) != 0:
            with tqdm(total=len(symbol_list)) as pbar:
                with futures.ThreadPoolExecutor(max_workers=self.thread_num) as executor:
                    to_do: dict= {}
                    for symbol in symbol_list:
                        future = executor.submit(self.insert_single_symbol, symbol)
                        future.add_done_callback(lambda _:pbar.update())
                        to_do[future] = symbol
                    for future in futures.as_completed(to_do):
                        try:
                            _ = future.result()
                        except Exception as e:
                            logger.error(f'{to_do[future]} error: {e}')
            self.close_connection()
        else:
            logger.error(f'{symbol_list = }')
        
    def insert_single_day(self, date):
        """ 插入单日数据"""
        client, sql_template = self.init_client()
        # f_path = f'{self.fpath}/{self.data_type}/{self.mode}/{date}'
        # sh_template: str = sql_template[self.sql_path + '_sh']
        # sz_template: str = sql_template[self.sql_path + '_sz']
        for k,v in self.stock_type_dict.items():
            sql_template = sql_template[k]
            if len(v) != 0:
                for stock in v:
                    f_path = f'{self.fpath}/{self.data_type}/{self.mode}/{date}/{stock}/*.parquet'
                    sql = sql_template.format(
                        file_path = f_path.replace("'", "\\'")
                    )
                    try:
                        client.command(sql)
                    except Exception as e:
                        logger.error(f'{date} executor failed: {e}')
    
    def insert_date(self, date_list) -> None:
        """ 按日期插入"""
        if len(date_list) != 0:
            # ''' debug '''
            # for date in date_list:
            #     self.insert_single_day(date)
            with tqdm(total=len(date_list)) as pbar:
                with futures.ThreadPoolExecutor(max_workers=self.thread_num) as executor:
                    to_do: dict= {}
                    for date in date_list:
                        future = executor.submit(self.insert_single_day, date)
                        future.add_done_callback(lambda _:pbar.update())
                        to_do[future] = date
                    for future in futures.as_completed(to_do):
                        try:
                            _ = future.result()
                        except Exception as e:
                            logger.error(f'{to_do[future]} error: {e}')
            self.close_connection()
        else:
            logger.error(f'{date_list = }')

            
if __name__ == '__main__':
    '''
    fpath: 为clickhouse File 可以访问的本地的地址
    sql_path: 为存储insert sql语句的基本模板
    config: 为config.json文件中连接clickhouse的配置项
    '''
    import time
    import os
    import sys
    fun = str(sys.argv[1])

    attribute: dict = {}
    if fun == '0':
        attribute = {
            "fpath": '/mnt/nfs_117_data/DataBase',
            "sql_path": f'{os.path.join(os.path.dirname(__file__), 'create/taq_sz')}',
            "thread_num": 20,
            "data_type": 'TAQ',
            "mode": 'STOCK',
            "begin_date": '20250815',
            "end_date": ''
        }
    else:
        attribute = {
            "fpath": '/mnt/nfs_117_data/DataBase',
            "sql_path": f'{os.path.join(os.path.dirname(__file__), 'create/taq_sz')}',
            "thread_num": 20,
            "data_type": 'TAQ',
            "mode": 'Date',
            "begin_date": '20250815',
            "end_date": ''
        }

    config: dict = parse_json()

    start = time.time()    
    # task = Insert(fpath=fpath, sql_path=sql_path, thread_num=thread_num, config=config)
    task = Insert(**attribute, config=config)
    end = time.time()
    print(end - start)


    