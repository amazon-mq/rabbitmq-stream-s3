/* Shared types and events for the GC model with a manifest history.

   With a grace period, the plugin keeps every root committed within it, not only
   the current one. Each kept root references a tree of group objects, and a
   group stays in use while any kept root references it.

   The bucket can also hold roots that were never committed: a deposed writer
   uploads its root and then loses the conditional write in Khepri. Such a root
   is built on the same parent as the committed one, but not necessarily with
   the same first entry, and GC cannot tell it from a kept root without reading
   the parent refs of the roots around it.

   The model is one stream on the writer's node. The freshness guards for a
   lagging manifest cache are proven in ../gc-decision; here the current root is
   read atomically. Fragments are left out: retention deletes them when it drops
   them, as without a history, so only group objects are kept for the grace
   period. */

/* A group object in S3, keyed by its first offset and UID. */
type Grp = (offset: int, uid: int);

/* The kind of a root's first entry. */
enum LeadKind { LEAD_NONE, LEAD_FRAGMENT, LEAD_GROUP, LEAD_KGROUP }

/* A committed root. first is the first offset of its first entry, floor is its
   first_offset, and (lead, leadKind) is its first entry. groups is every group
   object in its tree, at any depth. reset marks the empty root a reset installs
   when the remote tier shares no chunk with the leader.

   resets is the record of resets the root carries: the first offset of each
   reset root that was still kept when this root was committed.

   historyFirst is the lowest first-entry offset of any root kept when this root
   was committed, itself included. The writer computes it: it deletes old roots
   itself, so it knows which are kept, and it follows the parent refs to tell
   committed roots from uncommitted ones. The store fills both in at commit
   time. */
type Root = (id: int, first: int, floor: int, lead: Grp, leadKind: LeadKind,
             groups: set[Grp], reset: bool, resets: seq[int], historyFirst: int);

/* A writer step: PUT the new group objects, then commit the root. */
type Step = (puts: seq[Grp], root: Root);

/* Which bound GC deletes a group below:
     - WRITER_BOUND:      the current root's historyFirst
     - TWO_ROOTS:         the lowest of the first-entry offsets of the oldest root
                          in the bucket and the current root, and each reset in
                          the current root's record. The oldest root in the
                          bucket may be one that was never committed
     - NO_RECORD:         TWO_ROOTS without the record of resets
     - FLOOR_AND_LEADING: below the lower first_offset of the two roots, except
                          the leading group of either, and no group at all when
                          either root leads with a kilo-group (today's rule,
                          applied to two roots)
     - OLDEST_ONLY:       below the oldest root's first-entry offset */
enum Rule { WRITER_BOUND, TWO_ROOTS, NO_RECORD, FLOOR_AND_LEADING, OLDEST_ONLY }

/* The store: S3 objects, the kept roots in commit order (Khepri holds the last
   one as the current root), and every root object in the bucket in upload
   order. */
event ePutGroup: (from: machine, g: Grp);
event ePutUncommitted: (from: machine, root: Root);
event eCommit: (from: machine, root: Root);
event eExpireOldest: (from: machine);
event eDeleteGroup: (from: machine, g: Grp);
event eAck;
event eReadOldest: (from: machine);
event eReadHead: (from: machine);
event eRootResult: Root;
event eListGroups: (from: machine);
event eGroupList: set[Grp];
event eHasGroup: (from: machine, g: Grp);
event eHasResult: bool;

/* Writer and reaper control. */
event eWriterRun;
event eWriterDone;
event eReaperExpire: int;
event eReaperDone;

/* GC sweep steps, driven explicitly so a driver can interleave commits and
   expiries between them. */
event eGcSnapshot;
event eGcSnapshotDone;
event eGcClassify;
event eGcClassifyDone;
event eGcExecute;
event eGcExecuteDone;

/* Spec events, announced by the store as its state changes. */
event eRootCommitted: Root;
event eRootExpired: Root;
event eGroupDeleted: Grp;

fun minInt(a: int, b: int): int {
  if (a < b) { return a; }
  return b;
}

/* Whether GC may delete g given the oldest root in the bucket and the current
   root. */
fun deletable(rule: Rule, g: Grp, oldest: Root, head: Root): bool {
  var bound: int;
  var i: int;
  if (rule == WRITER_BOUND) {
    return g.offset < head.historyFirst;
  }
  if (rule == TWO_ROOTS || rule == NO_RECORD) {
    bound = minInt(oldest.first, head.first);
    if (rule == TWO_ROOTS) {
      while (i < sizeof(head.resets)) {
        bound = minInt(bound, head.resets[i]);
        i = i + 1;
      }
    }
    return g.offset < bound;
  }
  if (rule == OLDEST_ONLY) {
    return g.offset < oldest.first;
  }
  if (oldest.leadKind == LEAD_KGROUP || head.leadKind == LEAD_KGROUP) {
    return false;
  }
  if (oldest.leadKind == LEAD_GROUP && g == oldest.lead) {
    return false;
  }
  if (head.leadKind == LEAD_GROUP && g == head.lead) {
    return false;
  }
  return g.offset < minInt(oldest.floor, head.floor);
}
