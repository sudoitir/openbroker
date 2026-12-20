# ADR-0052: An ActiveMQ Classic connection is a network of store groups

- **Status**: accepted
- **Date**: 2026-12-20
- **Deciders**: Mahdi Amirabdollahi
- **Supersedes**: the shared-store group of [ADR-0046](0046-the-activemq-classic-mapping-jolokia-openwire-and-a-declared-shared-store-group.md) (its Jolokia and OpenWire mapping stands)

## Context

ADR-0046 treats every declared node as one shared-store group: at most one node holds the store lock, and two nodes
that both serve fail `FAILED_PRECONDITION`. A network of brokers, which is independent stores joined by network
connectors and the most common Classic topology after a single broker, cannot be connected that way. Both brokers
serve, and every call fails with "both serve, but the declared nodes are one shared-store group".

Where it could connect, the driver still used one node for everything. Management and messaging picked the first live
node, so a call scoped to the second broker ran on the first, and a listing missed everything the second broker holds.
Classic reports its network connectors' bridges but not the endpoints of its peers, so the members of a network cannot
be found from one seed, and which nodes share a store is not something the broker reports either.

`NodeSpec` is a neutral API record with no options, and a connection option is validated against the driver's schema,
which refuses a key it does not know.

## Decision

**A store group is declared by an option, and a node in no group is its own group.** `activemq.store_groups` lists
groups separated by `;` and the node ids of a group separated by `,` (`a1,a2;b1,b2`). Whitespace and empty groups
are ignored. A node the option does not name is a group of one. The option is checked before anything is sent: a node
it does not declare, or one it puts in two groups, is `INVALID_ARGUMENT`.

**Each group is one broker of the network.** At most one node of a group serves, and `FAILED_PRECONDITION` for two
serving nodes applies only inside a group, naming the group. Each group is one `ClusterMember`, named by its node id
(a group of one) or by its node ids in declared order joined with `+`, and each node's `Membership.group` is that
name.

**Work runs where the scope says, one node per group.** Management and messaging pick the live node of a group (the
one that served last in that group first). A call scoped to a node runs on that node's group. A listing on the whole
cluster reads the live node of every group and reports each node's outcome, and a write on the whole cluster runs on
every group with one outcome per node. A browse, a count and a message action read or change one broker, so on a
network they must be scoped to one node (a message by id names its node in its shard). A send goes to the group that
served last, then the others. One OpenWire connection is kept per group.

**Network links are routes of class `LINK`.** The kind `activemq.network-bridge` (class `ROUTE`, `LIST` only) lists
each live bridge a broker's network connectors hold, read through Jolokia, with the remote broker as a
`RouteEndpoint.Remote`. A consumer that draws routes between brokers draws these the way it draws the bridges and
federation links of other systems.

**A queue is a dead-letter queue when the broker says so or its name does.** The queue MBean's `DLQ` attribute is
true only after something was dead-lettered, so a queue named `ActiveMQ.DLQ` or starting with `ActiveMQ.DLQ.` (the
defaults of the shared and the individual strategy) is one too. Jolokia exposes no MBean for the destination policy,
so a custom prefix is recognised by the attribute alone.

`openbroker-api` is unchanged: no SPI type is added.

## Consequences

- **Breaking, by behaviour.** A connection that declares several nodes and no `activemq.store_groups` is now a
  network of independent brokers, not one shared-store group. A shared-store pair must declare itself:
  `activemq.store_groups=<primary>,<standby>`. Left undeclared, the standby is reported as a member of its own that is
  `STANDBY` and lists nothing, so nothing fails silently, but the members are two. A single broker, and a network of
  brokers, need nothing.
- A listing on a network costs one batched read per live broker, as it does for Artemis.
- The names of a network are the caller's: the driver does not discover peers.
- A queue of the same name on two brokers is two resources, each placed on its node; they are not merged.
- Dead-letter recognition by name does not read the broker's policy, so a custom dead-letter prefix still depends on
  the `DLQ` attribute.

## Alternatives considered

- **A `Map<String,String> options` on `NodeSpec`.** It would put one driver's fact on an API record every driver and
  consumer carries. A per-node key (`activemq.store_group.<node>`) fails because the schema refuses unknown keys and
  an open key set cannot be declared.
- **Keeping "all one group" as the default, with a flag for a network.** It keeps the failing default for the common
  topology, and a network whose brokers are themselves pairs could not be expressed by a flag.
- **A new `ClusterMember` field for peers.** It is an API change, and a bridge has counters and a state of its own,
  which is what a resource carries.
- **Reading every node of a group.** A standby holds no queues and serves no client, so reading it costs a call and
  adds nothing.
- **An option listing custom dead-letter prefixes.** Speculative until someone needs it.
