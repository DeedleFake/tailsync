package daemon

type TestHooks = testHooks

func (c *Config) SetTestHooks(h TestHooks) {
	c.hooks = h
}
