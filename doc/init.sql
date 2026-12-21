-- 创建触发器函数：用于在更新记录时自动更新update_time字段
CREATE OR REPLACE FUNCTION update_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    -- 在更新操作前，将update_time字段设置为当前时间戳
    NEW.update_time = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


-- 创建股票基本信息表
CREATE TABLE base_stock_info (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- TS代码，用于标识股票在Tushare中的唯一编码
    ts_code VARCHAR(20),
    -- 股票编码，公司上市股票代码
    stock_code VARCHAR(20),
    -- 股票名称
    stock_name VARCHAR(20),
    -- 拼音缩写，股票名称的拼音首字母
    cnspell VARCHAR(10),
    -- 市场编码，如: SH, SZ
    market_code VARCHAR(5),
    -- 市场名称，如: 上海交易所, 深圳交易所
    market_name VARCHAR(20),
    -- 交易所编码
    exchange_code VARCHAR(10),
    -- 板块编码
    sector_code VARCHAR(20),
    -- 板块名称
    sector_name VARCHAR(20),
    -- 行业编码
    industry_code VARCHAR(20),
    -- 行业名称
    industry_name VARCHAR(20),
    -- 上市状态：L-上市，D-退市，P-暂停上市
    list_status VARCHAR(2),
    -- 上市日期
    list_date VARCHAR(8),
    -- 退市日期
    delist_date VARCHAR(8),
    -- 股票类型（与数据源保持一致）
    type VARCHAR(20),
    -- 数据创建时间，插入记录时自动设置当前时间
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- 数据修改时间，更新记录时自动更新为当前时间
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建唯一约束，确保TS代码唯一
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uk_base_stock_info_code'
          AND connamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
    ) THEN
        ALTER TABLE base_stock_info ADD CONSTRAINT uk_base_stock_info_code UNIQUE (ts_code);
    END IF;
END $$;

-- 创建索引以提高查询性能
-- 股票编码索引，常用于按股票代码查询
CREATE INDEX idx_base_stock_info_stock_code ON base_stock_info (stock_code);
-- 市场编码索引，常用于按市场筛选
CREATE INDEX idx_base_stock_info_market_code ON base_stock_info (market_code);
-- 上市状态索引，常用于筛选上市/退市股票
CREATE INDEX idx_base_stock_info_list_status ON base_stock_info (list_status);
-- 行业编码索引，常用于按行业筛选
CREATE INDEX idx_base_stock_info_industry_code ON base_stock_info (industry_code);

-- 表注释
COMMENT ON TABLE base_stock_info IS '股票基本信息表';

-- 字段注释
COMMENT ON COLUMN base_stock_info.id IS '主键，自增ID';
COMMENT ON COLUMN base_stock_info.ts_code IS 'TS代码，Tushare系统中的唯一标识';
COMMENT ON COLUMN base_stock_info.stock_code IS '股票代码，交易所公布的股票编码';
COMMENT ON COLUMN base_stock_info.stock_name IS '股票名称';
COMMENT ON COLUMN base_stock_info.cnspell IS '股票名称的拼音缩写';
COMMENT ON COLUMN base_stock_info.market_code IS '市场编码，如SH(上海)、SZ(深圳)';
COMMENT ON COLUMN base_stock_info.market_name IS '市场名称';
COMMENT ON COLUMN base_stock_info.exchange_code IS '交易所编码';
COMMENT ON COLUMN base_stock_info.sector_code IS '板块编码';
COMMENT ON COLUMN base_stock_info.sector_name IS '板块名称';
COMMENT ON COLUMN base_stock_info.industry_code IS '行业分类编码';
COMMENT ON COLUMN base_stock_info.industry_name IS '行业分类名称';
COMMENT ON COLUMN base_stock_info.list_status IS '上市状态：L-上市，D-退市，P-暂停上市';
COMMENT ON COLUMN base_stock_info.list_date IS '上市日期，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN base_stock_info.delist_date IS '退市日期，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN base_stock_info.type IS '股票类型，来源于数据源定义';
COMMENT ON COLUMN base_stock_info.create_time IS '数据创建时间，记录插入时间';
COMMENT ON COLUMN base_stock_info.update_time IS '数据修改时间，记录最后更新时间';

-- 创建触发器：在base_stock_info表更新时自动调用上面的函数
CREATE TRIGGER update_base_stock_info_modtime 
BEFORE UPDATE ON base_stock_info 
FOR EACH ROW 
EXECUTE FUNCTION update_modified_column();


-- 基本面信息表
CREATE TABLE base_fundamentals_info (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- TS代码，关联股票基本信息
    ts_code VARCHAR(20),
    -- 股票编码，用于业务查询
    stock_code VARCHAR(20),
    -- 股票名称
    stock_name VARCHAR(20),
    -- 信息披露日期，财报发布日期
    disclosure_date TIMESTAMP,
    -- 总股本，单位：股
    total_share NUMERIC(20, 4),
    -- 流通股本，单位：股
    float_share NUMERIC(20, 4),
    -- 数据创建时间，插入时自动设置
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- 数据修改时间，更新时自动更新
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建唯一约束，确保TS代码+披露日期唯一
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uk_base_fundamentals_info_code_date'
          AND connamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
    ) THEN
        ALTER TABLE base_fundamentals_info ADD CONSTRAINT uk_base_fundamentals_info_code_date UNIQUE (ts_code, disclosure_date);
    END IF;
END $$;

-- 创建索引以提高查询性能
-- TS代码索引
CREATE INDEX idx_base_fundamentals_info_ts_code ON base_fundamentals_info (ts_code);
-- 股票编码索引
CREATE INDEX idx_base_fundamentals_info_stock_code ON base_fundamentals_info (stock_code);
-- 信息披露日期索引
CREATE INDEX idx_base_fundamentals_info_disclosure_date ON base_fundamentals_info (disclosure_date);

-- 表注释
COMMENT ON TABLE base_fundamentals_info IS '基本面信息表';

-- 字段注释
COMMENT ON COLUMN base_fundamentals_info.id IS '主键，自增ID';
COMMENT ON COLUMN base_fundamentals_info.ts_code IS 'TS代码，关联base_stock_info.ts_code';
COMMENT ON COLUMN base_fundamentals_info.stock_code IS '股票编码，关联base_stock_info.stock_code';
COMMENT ON COLUMN base_fundamentals_info.stock_name IS '股票名称';
COMMENT ON COLUMN base_fundamentals_info.disclosure_date IS '信息披露日期，财报发布日期';
COMMENT ON COLUMN base_fundamentals_info.total_share IS '总股本，单位：股，精确到4位小数';
COMMENT ON COLUMN base_fundamentals_info.float_share IS '流通股本，单位：股，精确到4位小数';
COMMENT ON COLUMN base_fundamentals_info.create_time IS '数据创建时间，记录插入时间';
COMMENT ON COLUMN base_fundamentals_info.update_time IS '数据修改时间，记录最后更新时间';

-- 创建触发器：在base_fundamentals_info表更新时自动调用上面的函数
CREATE TRIGGER update_base_fundamentals_info_modtime 
BEFORE UPDATE ON base_fundamentals_info 
FOR EACH ROW 
EXECUTE FUNCTION update_modified_column();



-- 交易日历表
CREATE TABLE base_trade_calendar (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- 自然日日期，格式：yyyy-mm-dd
    calendar_date VARCHAR(10) NOT NULL,
    -- 是否交易日：0-否，1-是
    is_trading_day SMALLINT NOT NULL
);

-- 创建索引以提高查询性能
-- 自然日日期索引，唯一约束确保日期不重复
CREATE UNIQUE INDEX idx_base_trade_calendar_calendar_date ON base_trade_calendar (calendar_date);
-- 是否交易日索引，用于快速筛选交易日或非交易日
CREATE INDEX idx_base_trade_calendar_is_trading_day ON base_trade_calendar (is_trading_day);

-- 表注释
COMMENT ON TABLE base_trade_calendar IS '交易日历表';

-- 字段注释
COMMENT ON COLUMN base_trade_calendar.id IS '主键，自增ID';
COMMENT ON COLUMN base_trade_calendar.calendar_date IS '自然日日期，格式为yyyy-mm-dd';
COMMENT ON COLUMN base_trade_calendar.is_trading_day IS '是否交易日：0-否，1-是';


-- 指数数据表
CREATE TABLE trade_index_info (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- TS代码，用于标识指数在Tushare中的唯一编码
    ts_code VARCHAR(20),
    -- 指数编码，交易所公布的指数代码
    index_code VARCHAR(20),
    -- 指数名称
    index_name VARCHAR(20),
    -- 交易日，格式：yyyyMMdd
    trade_date VARCHAR(8),
    -- 今日开盘价，精度：小数点后4位；单位：人民币元
    open NUMERIC(20, 4),
    -- 最高价，精度：小数点后4位；单位：人民币元
    high NUMERIC(20, 4),
    -- 最低价，精度：小数点后4位；单位：人民币元
    low NUMERIC(20, 4),
    -- 今日收盘价，精度：小数点后4位；单位：人民币元
    close NUMERIC(20, 4),
    -- 昨日收盘价，精度：小数点后4位；单位：人民币元
    preclose NUMERIC(20, 4),
    -- 成交量，单位：股
    volume NUMERIC(20, 0),
    -- 成交额，精度：小数点后4位；单位：人民币元
    amount NUMERIC(20, 4),
    -- 涨跌幅，精度：小数点后6位
    change_rate NUMERIC(10, 6),
    -- 数据创建时间，插入记录时自动设置当前时间
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- 数据修改时间，更新记录时自动更新为当前时间
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建索引以提高查询性能
-- TS代码索引
CREATE INDEX idx_trade_index_info_ts_code ON trade_index_info (ts_code);
-- 指数编码索引
CREATE INDEX idx_trade_index_info_index_code ON trade_index_info (index_code);
-- 交易日索引
CREATE INDEX idx_trade_index_info_trade_date ON trade_index_info (trade_date);
-- 组合索引：指数编码+交易日，常用于查询特定指数的历史数据
CREATE INDEX idx_trade_index_info_index_code_trade_date ON trade_index_info (index_code, trade_date);
-- 组合索引：TS代码+交易日，常用于查询特定TS代码的历史数据
CREATE INDEX idx_trade_index_info_ts_code_trade_date ON trade_index_info (ts_code, trade_date);

-- 表注释
COMMENT ON TABLE trade_index_info IS '指数数据表';

-- 字段注释
COMMENT ON COLUMN trade_index_info.id IS '主键，自增ID';
COMMENT ON COLUMN trade_index_info.ts_code IS 'TS代码，Tushare系统中的唯一标识';
COMMENT ON COLUMN trade_index_info.index_code IS '指数编码，交易所公布的指数代码';
COMMENT ON COLUMN trade_index_info.index_name IS '指数名称';
COMMENT ON COLUMN trade_index_info.trade_date IS '交易日，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN trade_index_info.open IS '今日开盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.high IS '最高价，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.low IS '最低价，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.close IS '今日收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.preclose IS '昨日收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.volume IS '成交量，单位：股，整数';
COMMENT ON COLUMN trade_index_info.amount IS '成交额，单位：元，精确到4位小数';
COMMENT ON COLUMN trade_index_info.change_rate IS '涨跌幅，百分比，精确到6位小数';
COMMENT ON COLUMN trade_index_info.create_time IS '数据创建时间，记录插入时间';
COMMENT ON COLUMN trade_index_info.update_time IS '数据修改时间，记录最后更新时间';

-- 创建触发器：在trade_index_info表更新时自动调用上面的函数
CREATE TRIGGER update_trade_index_info_modtime 
BEFORE UPDATE ON trade_index_info 
FOR EACH ROW 
EXECUTE FUNCTION update_modified_column();


-- 历史日K线数据表
CREATE TABLE his_kline_day (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- TS代码，Tushare系统中的唯一标识
    ts_code VARCHAR(20),
    -- 股票编码
    stock_code VARCHAR(20),
    -- 股票名称
    stock_name VARCHAR(20),
    -- 交易日，格式：yyyyMMdd
    trade_date VARCHAR(8),
    -- 今日开盘价，精度：小数点后4位；单位：人民币元
    open NUMERIC(20, 4),
    -- 最高价，精度：小数点后4位；单位：人民币元
    high NUMERIC(20, 4),
    -- 最低价，精度：小数点后4位；单位：人民币元
    low NUMERIC(20, 4),
    -- 今日收盘价，精度：小数点后4位；单位：人民币元
    close NUMERIC(20, 4),
    -- 昨日收盘价，精度：小数点后4位；单位：人民币元
    preclose NUMERIC(20, 4),
    -- 成交量，单位：股
    volume NUMERIC(20, 0),
    -- 成交额，精度：小数点后4位；单位：人民币元
    amount NUMERIC(20, 4),
    -- 交易状态：1-正常交易，0-停牌
    trade_status SMALLINT,
    -- 是否ST股：1-是，0-否
    is_st BOOLEAN,
    -- 复权状态：1-后复权，2-前复权，3-不复权
    adjust_flag SMALLINT,
    -- 涨跌幅，精度：小数点后6位
    change_rate NUMERIC(10, 6),
    -- 换手率，百分比
    turnover_rate NUMERIC(10, 6),
    -- 滚动市盈率，TTM算法
    pe_ttm NUMERIC(20, 6),
    -- 市净率
    pb_rate NUMERIC(20, 6),
    -- 滚动市销率，TTM算法
    ps_ttm NUMERIC(20, 6),
    -- 滚动市现率，TTM算法
    pcf_ttm NUMERIC(20, 6),
    -- 基本面披露日期，格式：yyyyMMdd
    fundamentals_disclosure_date VARCHAR(8),
    -- 总股本，单位：股
    total_share NUMERIC(20, 4),
    -- 流通股本，单位：股
    float_share NUMERIC(20, 4),
    -- 数据来源
    source VARCHAR(20),
    -- 数据创建时间，插入记录时自动设置当前时间
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- 数据修改时间，更新记录时自动更新为当前时间
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建唯一约束，确保同一股票同一交易日仅一条记录
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uk_his_kline_day_code_date'
          AND connamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
    ) THEN
        ALTER TABLE his_kline_day ADD CONSTRAINT uk_his_kline_day_code_date UNIQUE (ts_code, trade_date);
    END IF;
END $$;

-- 创建索引以提高查询性能
-- 组合索引：TS代码+交易日（保留）
CREATE INDEX idx_his_kline_day_ts_code_trade_date ON his_kline_day (ts_code, trade_date);

-- 表注释
COMMENT ON TABLE his_kline_day IS '历史日K线数据表';

-- 字段注释
COMMENT ON COLUMN his_kline_day.id IS '主键，自增ID';
COMMENT ON COLUMN his_kline_day.ts_code IS 'TS代码，Tushare系统中的唯一标识';
COMMENT ON COLUMN his_kline_day.stock_code IS '股票编码，交易所公布的股票代码';
COMMENT ON COLUMN his_kline_day.stock_name IS '股票名称';
COMMENT ON COLUMN his_kline_day.trade_date IS '交易日，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN his_kline_day.open IS '今日开盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.high IS '最高价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.low IS '最低价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.close IS '今日收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.preclose IS '昨日收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.volume IS '成交量，单位：股，整数';
COMMENT ON COLUMN his_kline_day.amount IS '成交额，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_day.trade_status IS '交易状态：1-正常交易，0-停牌';
COMMENT ON COLUMN his_kline_day.is_st IS '是否ST股：1-是，0-否';
COMMENT ON COLUMN his_kline_day.adjust_flag IS '复权状态：1-后复权，2-前复权，3-不复权';
COMMENT ON COLUMN his_kline_day.change_rate IS '涨跌幅，百分比，精确到6位小数。计算方式：[(指定交易日的收盘价-指定交易日前收盘价)/指定交易日前收盘价]*100%';
COMMENT ON COLUMN his_kline_day.turnover_rate IS '换手率，百分比。计算方式：[指定交易日的成交量(股)/指定交易日的股票的流通股总股数(股)]*100%';
COMMENT ON COLUMN his_kline_day.pe_ttm IS '滚动市盈率，TTM算法。计算方式：(指定交易日的股票收盘价/指定交易日的每股盈余TTM)=(指定交易日的股票收盘价*截至当日公司总股本)/归属母公司股东净利润TTM';
COMMENT ON COLUMN his_kline_day.pb_rate IS '市净率。计算方式：(指定交易日的股票收盘价/指定交易日的每股净资产)=总市值/(最近披露的归属母公司股东的权益-其他权益工具)';
COMMENT ON COLUMN his_kline_day.ps_ttm IS '滚动市销率，TTM算法。计算方式：(指定交易日的股票收盘价/指定交易日的每股销售额)=(指定交易日的股票收盘价*截至当日公司总股本)/营业总收入TTM';
COMMENT ON COLUMN his_kline_day.pcf_ttm IS '滚动市现率，TTM算法。计算方式：(指定交易日的股票收盘价/指定交易日的每股现金流TTM)=(指定交易日的股票收盘价*截至当日公司总股本)/现金以及现金等价物净增加额TTM';
COMMENT ON COLUMN his_kline_day.fundamentals_disclosure_date IS '基本面披露日期，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN his_kline_day.total_share IS '总股本，单位：股，精确到4位小数';
COMMENT ON COLUMN his_kline_day.float_share IS '流通股本，单位：股，精确到4位小数';
COMMENT ON COLUMN his_kline_day.source IS '数据来源';
COMMENT ON COLUMN his_kline_day.create_time IS '数据创建时间，记录插入时间';
COMMENT ON COLUMN his_kline_day.update_time IS '数据修改时间，记录最后更新时间';

-- 创建触发器：在his_kline_day表更新时自动调用上面的函数
CREATE TRIGGER update_his_kline_day_modtime 
BEFORE UPDATE ON his_kline_day 
FOR EACH ROW 
EXECUTE FUNCTION update_modified_column();


-- 历史5分钟K线数据表
CREATE TABLE his_kline_5min (
    -- 主键，自增
    id BIGSERIAL PRIMARY KEY,
    -- TS代码，Tushare系统中的唯一标识
    ts_code VARCHAR(20),
    -- 股票编码
    stock_code VARCHAR(20),
    -- 股票名称
    stock_name VARCHAR(20),
    -- 交易日，格式：yyyyMMdd
    trade_date VARCHAR(8),
    -- 交易时间，格式：hhmm，表示该5分钟时段的开始时间
    trade_time VARCHAR(4),
    -- 交易时间，格式：yyyyMMddhhmm，表示该5分钟时段的开始时间
    trade_datetime VARCHAR(12),
    -- 该5分钟时段开盘价，精度：小数点后4位；单位：人民币元
    open NUMERIC(20, 4),
    -- 该5分钟时段最高价，精度：小数点后4位；单位：人民币元
    high NUMERIC(20, 4),
    -- 该5分钟时段最低价，精度：小数点后4位；单位：人民币元
    low NUMERIC(20, 4),
    -- 该5分钟时段收盘价，精度：小数点后4位；单位：人民币元
    close NUMERIC(20, 4),
    -- 前一5分钟时段收盘价，精度：小数点后4位；单位：人民币元
    preclose NUMERIC(20, 4),
    -- 该5分钟时段成交量，单位：股
    volume NUMERIC(20, 0),
    -- 该5分钟时段成交额，精度：小数点后4位；单位：人民币元
    amount NUMERIC(20, 4),
    -- 复权状态：1-后复权，2-前复权，3-不复权
    adjust_flag SMALLINT,
    -- 该5分钟时段涨跌幅，精度：小数点后6位
    change_rate NUMERIC(10, 6),
    -- 该5分钟时段换手率，百分比
    turnover_rate NUMERIC(10, 6),
    -- 数据创建时间，插入记录时自动设置当前时间
    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    -- 数据修改时间，更新记录时自动更新为当前时间
    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建索引以提高查询性能
-- TS代码索引
CREATE INDEX idx_his_kline_5min_ts_code ON his_kline_5min (ts_code);
-- 股票编码索引
CREATE INDEX idx_his_kline_5min_stock_code ON his_kline_5min (stock_code);
-- 交易日索引
CREATE INDEX idx_his_kline_5min_trade_date ON his_kline_5min (trade_date);
-- 交易时间索引
CREATE INDEX idx_his_kline_5min_trade_time ON his_kline_5min (trade_time);
-- 组合索引：TS代码+交易日+交易时间，用于按股票和时间范围查询
CREATE INDEX idx_his_kline_5min_ts_code_trade_date_trade_time ON his_kline_5min (ts_code, trade_date, trade_time);
-- 组合索引：股票编码+交易日+交易时间
CREATE INDEX idx_his_kline_5min_stock_code_trade_date_trade_time ON his_kline_5min (stock_code, trade_date, trade_time);
-- 复权状态索引
CREATE INDEX idx_his_kline_5min_adjust_flag ON his_kline_5min (adjust_flag);

-- 表注释
COMMENT ON TABLE his_kline_5min IS '历史5分钟K线数据表';

-- 字段注释
COMMENT ON COLUMN his_kline_5min.id IS '主键，自增ID';
COMMENT ON COLUMN his_kline_5min.ts_code IS 'TS代码，Tushare系统中的唯一标识';
COMMENT ON COLUMN his_kline_5min.stock_code IS '股票编码，交易所公布的股票代码';
COMMENT ON COLUMN his_kline_5min.stock_name IS '股票名称';
COMMENT ON COLUMN his_kline_5min.trade_date IS '交易日，格式为yyyyMMdd的字符串';
COMMENT ON COLUMN his_kline_5min.trade_time IS '交易时间，格式为hhmm的字符串，表示该5分钟时段的开始时间';
COMMENT ON COLUMN his_kline_5min.trade_datetime IS '交易时间，格式为yyyyMMddhhmm的字符串，表示该5分钟时段的开始时间';
COMMENT ON COLUMN his_kline_5min.open IS '该5分钟时段开盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.high IS '该5分钟时段最高价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.low IS '该5分钟时段最低价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.close IS '该5分钟时段收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.preclose IS '前一5分钟时段收盘价，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.volume IS '该5分钟时段成交量，单位：股，整数';
COMMENT ON COLUMN his_kline_5min.amount IS '该5分钟时段成交额，单位：元，精确到4位小数';
COMMENT ON COLUMN his_kline_5min.adjust_flag IS '复权状态：1-后复权，2-前复权，3-不复权';
COMMENT ON COLUMN his_kline_5min.change_rate IS '该5分钟时段涨跌幅，百分比，精确到6位小数。计算方式：[(该时段收盘价-前一时段收盘价)/前一时段收盘价]*100%';
COMMENT ON COLUMN his_kline_5min.turnover_rate IS '该5分钟时段换手率，百分比。计算方式：[该时段成交量(股)/股票的流通股总股数(股)]*100%';
COMMENT ON COLUMN his_kline_5min.create_time IS '数据创建时间，记录插入时间';
COMMENT ON COLUMN his_kline_5min.update_time IS '数据修改时间，记录最后更新时间';

-- 创建触发器：在his_kline_5min表更新时自动调用上面的函数
CREATE TRIGGER update_his_kline_5min_modtime 
BEFORE UPDATE ON his_kline_5min 
FOR EACH ROW 
EXECUTE FUNCTION update_modified_column();


-- ============================================================
-- raw 兜底台账（日K线raw兜底与自动恢复方案 V1.0，2026-11-18）
-- 追踪 qfq 尾部缺口（THS 前复权未发布）期间用 raw 值兜底的行：
--   status='fallback'      已兜底待恢复（行级标记 his_kline_day.source='TDXAPI_RAWFB'）
--   status='skip_exrights' 除权校验未过、未兜底（等 THS 恢复后正常入库）
--   status='recovered'     恢复阶段用 qfq 覆盖销账（source 回归 TDXAPI）
-- ============================================================
CREATE TABLE IF NOT EXISTS kline_day_raw_fallback (
    id bigserial PRIMARY KEY,
    ts_code varchar(16) NOT NULL,
    trade_date varchar(8) NOT NULL,
    status varchar(16) NOT NULL,
    reason varchar(32),
    q_factor numeric,
    raw_close numeric,
    fallback_at timestamptz DEFAULT now(),
    recovered_at timestamptz,
    recover_source varchar(24),
    CONSTRAINT kline_day_raw_fallback_pk UNIQUE (ts_code, trade_date)
);
