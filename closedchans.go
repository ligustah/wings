package wings

// closedChanStream holds every channel the relay has seen closed, by channel
// key, so a restarted coordinator knows it without opening the channel's
// streams: a long run leaves thousands, and opening them all at once exhausts the
// coordinator's threads.
const closedChanStream = statePrefix + "closedchannels"

// closedChannel is one channel seen closed, or with Gone, one whose data has
// been dropped.
type closedChannel struct {
	Key  string `json:"key"`
	Gone bool   `json:"gone,omitempty"`
}

func (r closedChannel) stateKey() string { return r.Key }
func (r closedChannel) removed() bool    { return r.Gone }

func goneChannel(key string) closedChannel { return closedChannel{Key: key, Gone: true} }

// loadClosedChannels reads which channels a previous coordinator saw closed.
func (c *Cluster) loadClosedChannels() {
	recs, err := c.closedChans.latest(c.ctx)
	if err != nil {
		c.log.Warn("wings: could not read which channels are closed; folding every channel instead", "err", err)
		return
	}
	r := c.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range recs {
		r.closedKeys[rec.Key] = true
	}
}

// knownClosed reports whether the channel under key is recorded closed, giving
// the relay its counts without folding its streams.
func (c *Cluster) knownClosed(key string) bool {
	r := c.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closedKeys[key] {
		return false
	}
	if r.channels[key] == nil {
		r.channels[key] = &relayChannel{closed: true}
	}
	return true
}

// recordClosed notes that the channel under key is closed.
func (c *Cluster) recordClosed(key string) {
	r := c.relay
	r.mu.Lock()
	known := r.closedKeys[key]
	r.closedKeys[key] = true
	r.mu.Unlock()
	if !known {
		c.closedChans.put(closedChannel{Key: key})
		c.forgetFoldCursors(key)
	}
}

// forgetClosed drops the record of the channel under key, whose data is gone.
func (c *Cluster) forgetClosed(key string) {
	r := c.relay
	r.mu.Lock()
	known := r.closedKeys[key]
	delete(r.closedKeys, key)
	r.mu.Unlock()
	if known {
		c.closedChans.remove(key)
	}
}

// forgetClosedAbsent drops the records of closed channels none of whose streams
// are among present, the keys of every channel stream on storage.
func (c *Cluster) forgetClosedAbsent(present []string) {
	on := make(map[string]bool, len(present))
	for _, key := range present {
		on[key] = true
	}
	r := c.relay
	r.mu.Lock()
	var gone []string
	for key := range r.closedKeys {
		if !on[key] {
			gone = append(gone, key)
		}
	}
	r.mu.Unlock()
	for _, key := range gone {
		c.forgetClosed(key)
	}
}
