---
title: 读取
sidebar_position: 2
description: "消费者用迭代器读取分片：GetShardIterator 把迭代器放到分片的日志上，每次 GetRecords 返回记录和下一个迭代器。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "分片日志上的五种迭代器类型，以及从那里开始读取的 GetRecords 调用循环",
  "text": "以文字阅读本图",
  "shard": "一个分片，记录按到达顺序排列",
  "next": "下一条",
  "horizon": ["TRIM_", "HORIZON"],
  "timestamp": ["AT_", "TIMESTAMP"],
  "atSequence": ["AT_", "SEQUENCE_", "NUMBER"],
  "afterSequence": ["AFTER_", "SEQUENCE_", "NUMBER"],
  "latest": ["LATEST"],
  "getIterator": ["GetShardIterator", "分片、迭代器类型、位置"],
  "getRecords": ["GetRecords", "迭代器，上限 1000 或批大小"],
  "answer": ["记录和 NextShardIterator：", "下一次读取的迭代器；", "已关闭分片的末尾没有它"],
  "expiry": ["迭代器在签发 5 分钟后过期。", "空读取等待 poll_interval，默认 1 秒"],
  "type": "迭代器类型",
  "iterator": "迭代器"
};

# 读取

消费者用迭代器读取分片：`GetShardIterator` 把迭代器放到分片的日志上，每次 `GetRecords` 返回记录和下一个迭代器。

<Diagram name="iterator" words={words} />

迭代器类型决定第一次读取从哪里开始。`TRIM_HORIZON` 从分片仍保存的最旧记录开始。`LATEST` 从最新的记录之后开始，因此读取者只看到此后到达的记录。`AT_TIMESTAMP` 按到达时间戳，从某个时间点或其后到达的第一条记录开始。`AT_SEQUENCE_NUMBER` 从某一条记录开始，`AFTER_SEQUENCE_NUMBER` 从紧随其后的记录开始。

每个 [`KinesisPosition`](api:ruststream_kinesis::KinesisPosition) 都是其中一种类型：`horizon()`、`latest()`、`timestamp(ms)` 和 `sequence(shard, seq)`，最后一个指定某个分片中的某一条记录。已存储的检查点让分片从它所指记录之后打开。没有检查点的分片从 `LATEST` 打开，除非 `start_at(..)` 指定了另一个位置。`start_at(..)` 在启动时生效，作用于订阅打开时本实例拿到的分片，并优先于它们的检查点。指向过去的位置还会读取已关闭的分片，并且先读完父分片，再启动子分片；子分片在等待父分片期间保留自己的租约，之后同样从该位置打开。已经读完的分片只有在本实例同时拿到它的全部子分片时才会重读：否则某个子分片可能正被另一个实例读取，父分片的旧记录就会排到子分片的新记录之后。之后启动的读取者，无论是为子分片还是为从另一个实例接管的分片启动，都从检查点继续读取。没有检查点时，它以 `AT_SEQUENCE_NUMBER` 从该分片上一次读取所读到的第一条记录打开：每次读取在把这条记录交给处理器之前，先把它记入该分片的租约行，所以接管分片的实例会重新投递上一个持有者读过的记录，不会跳过任何记录。还没有人读过的子分片从 `TRIM_HORIZON` 打开。

一次 `GetRecords` 调用最多返回 10,000 条记录或 10 MB。本 crate 请求 1,000 条，批订阅则请求它的批大小。每个应答都带有下一个迭代器，读取者用它进行下一次调用。应答中没有记录时，读取者先等待描述符的 [`poll_interval`](api:ruststream_kinesis::KinesisStream::poll_interval)（默认一秒），再读取下一次。这样读取者就不会超出其分片允许的每秒五次读取。

迭代器在签发五分钟后过期。迭代器过期的读取者从已投递但尚未结算的第一条记录获取新的迭代器。没有这样的记录时，以及读取者因故障重新开始时，它从检查点继续。在 `seek` 或 `start_at(..)` 之后，只有当检查点由本次读取写入、或被另一个实例推进过时才算数；在此之前，读取者回到自己开始读取的位置。读到过记录之后，它绝不会从 `LATEST` 重新打开。被限流的读取等待一个轮询间隔，再用同一个迭代器重试。其他任何失败的读取都在订阅的流上报告，读取者等待一秒后用同一个迭代器重试，因为它仍然有效。连续失败十一次后，读取者停止并释放它的租约；订阅在下一次列出分片时重新获取该分片，新的读取者从旧读取者开始的地方读起。

[`KinesisStream`](api:ruststream_kinesis::KinesisStream) 使用流的共享吞吐量读取，即一个分片的所有消费者共用的每秒五次读取。生产者用 Kinesis Producer Library 聚合的记录报告为 [`KinesisError::AggregatedRecord`](api:ruststream_kinesis::KinesisError::AggregatedRecord)，不会交给处理器。

## 扇出读取者

[`KinesisFanOut`](api:ruststream_kinesis::KinesisFanOut) 把分片作为已注册的增强型扇出消费者来读取，每个分片有专用的每秒 2 MB。
记录不再由读取者索取，而是由服务推送：每个分片对应一个 `SubscribeToShard` 调用。
分片发现、租约、检查点以及子分片的顺序与上文相同。

一次订阅最多持续五分钟，读取者紧接着最后收到的延续序列号打开下一次订阅。
传输错误或错误事件同样会结束订阅，读取者以同样方式重新订阅。

```mermaid
sequenceDiagram
    participant R as 读取者
    participant K as Kinesis
    R->>K: SubscribeToShard(消费者, 位置)
    K-->>R: 事件：记录, 延续序列号
    K-->>R: 事件：记录, 延续序列号
    Note over K: 五分钟到期或出现错误
    K-->>R: 订阅结束
    R->>R: 等满五秒
    R->>K: SubscribeToShard(消费者, 延续序列号之后)
```

同一个消费者对同一个分片的第二次订阅，如果距上一次不足五秒，服务会拒绝，所以读取者会先等满这段时间再重新订阅。
定位会结束当前订阅并打开新的订阅，因此最多可能需要五秒才能生效。
收到 `LimitExceeded` 时，读取者等待一秒。
运行期间流或消费者被删除时，会在订阅上报告，并释放该分片的租约。

只有上一个事件的全部记录都进入容量为 64 的投递通道后，才会读取下一个事件。
未读取的字节留在 2 MiB 的 HTTP/2 流窗口中，读取者等待期间租约持续续期。
每个扇出订阅通过自己独立连接池的 SDK 客户端读取。

已关闭分片的最后一个事件带有 `ChildShards`。
读取者等该事件的记录结算完毕后，写入检查点 `SHARD_END`。
协调器在下一次列出分片时启动子分片，顺序在其父分片之后，与轮询读取者相同。

消费者在启动时、订阅打开时注册，且从不注销。

这一模型就是 Amazon Kinesis Data Streams 自己的模型（[`GetShardIterator`](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetShardIterator.html)、[`GetRecords`](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html)、[增强型扇出](https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html)、[聚合](https://github.com/awslabs/amazon-kinesis-producer/blob/master/aggregation-format.md)）。
