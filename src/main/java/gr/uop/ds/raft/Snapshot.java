package gr.uop.ds.raft;

/**
 * The KvStore of a node after it applied every entry up to lastIndex.
 * With it the node does not need those entries any more.
 * lastTerm is the term of the entry at lastIndex, the consistency check of AppendEntries
 * still asks for it when the first entry after the snapshot arrives.
 */
public record Snapshot(long lastIndex, long lastTerm, byte[] data) { }
