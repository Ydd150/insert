import time
import os
from insert import Insert, parse_json
import sys


if __name__ == '__main__':
    '''
    fpath: 为clickhouse File 可以访问的本地的地址
    sql_path: 为存储insert sql语句的基本模板
    config: 为config.json文件中连接clickhouse的配置项
    '''

    fun = str(sys.argv[1])

    attribute: dict = {}
    if fun == '0':
        attribute = {
            "fpath": '/mnt/nfs_117_data/DataBase',
            "sql_path": f'{os.path.join(os.path.dirname(__file__), 'create/taq_sz')}',
            "thread_num": 20,
            "data_type": 'TAQ',
            "mode": 'STOCK',
            "begin_date": '20250814',
            "end_date": ''
        }
    else:
        attribute = {
            "fpath": '/mnt/nfs_117_data/DataBase',
            "sql_path": f'{os.path.join(os.path.dirname(__file__), 'create/taq_sz')}',
            "thread_num": 20,
            "data_type": 'TAQ',
            "mode": 'Date',
            "begin_date": '20250814',
            "end_date": ''
        }

    config: dict = parse_json()

    start = time.time()    
    # task = Insert(fpath=fpath, sql_path=sql_path, thread_num=thread_num, config=config)
    task = Insert(**attribute, config=config)
    end = time.time()
    print(end - start)