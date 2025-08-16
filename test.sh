for f in /mnt/nfs_117_data/Database/ORDER/STOCK/000001.SZ/*.parquet; do
  /home/yuandd/clickhouse/bin/clickhouse-client --query "
    insert into test.test_table
    (
        Symbol, 
        TradingDate, 
        TradingTime, 
        SetID, 
        RecID, 
        OrderPrice, 
        OrderVolume, 
        OrderType, 
        UNIX, 
        Market, 
        SymbolSource, 
        OrderCode, 
        SecurityID
    )
    SELECT 
        Symbol, 
        TradingDate, 
        TradingTime, 
        SetID, 
        RecID, 
        OrderPrice,
        OrderVolume, 
        OrderType, 
        UNIX, 
        Market, 
        SymbolSource, 
        OrderCode, 
        SecurityID
    FROM file('$f', Parquet);
  "
  echo "Inserted $f"
done