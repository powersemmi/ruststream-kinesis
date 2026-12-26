---
sidebar_position: 1
title: start_at
description: "start_at opens the subscription at a position you name on every startup, ahead of the stored checkpoints."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# start_at

`start_at` opens the subscription at a [position](./index.md) you name on every startup, ahead of the stored checkpoints.

It is a clause of the attribute, `start_at(KinesisPosition::horizon())`, or [`.start_at(position)`](api:ruststream::runtime::SubscriberSettings::start_at) among the mount-site settings.
The shards this instance takes when the subscription opens are read from the position, whatever their [checkpoints](../settlement/index.md) say.
A shard another instance holds goes on from its checkpoint.
A position in the past (the horizon or a timestamp) also reaches the shards a split or a merge closed.
A shard already read to its end is read again when this instance took all of its children too.
Otherwise it stays finished, so an old record of a key never follows a newer one from its child.
A single instance takes every shard, unless the instance it replaces stopped without releasing its leases and they have not expired yet (ten seconds).
A parent is read from the position to its end before its children start, and a child keeps its lease while it waits and then opens at the position too.
The tip leaves closed shards alone.
A reader that starts again after a failure goes on from the checkpoint if this reading wrote it, else from the position: the checkpoint an earlier run left does not count.
A reader that takes a shard over from another instance resumes from the shard's checkpoint, or, without one, at the first record the shard's last reading read.
A child shard of a split or a merge with no checkpoint of its own opens at its oldest record, so no record of a resharded key is skipped.
A sequence position names a record of a shard that is being read: on a shard this instance does not read, or one already read to its end, it is refused, and the service stops at startup.
It suits a read model rebuilt from the retained stream on each boot.

## Example

The audit projection is rebuilt from the oldest retained entry on every startup, although it checkpointed every entry it read before.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kinesis_positions_start_at.rs#start_at"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kinesis_positions_start_at.rs#start_at"
```

</TabItem>
</Tabs>
