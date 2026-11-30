-- 分片配额改造：租约记住自己占的是哪个计数器分片，老记录回填到 0。
shard INTEGER DEFAULT 0 NOT NULL
