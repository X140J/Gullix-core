package JettyNat

func (info *Info) SetName(name string) {
	info.mu.Lock()
	info.Name = name
	info.Status = "Online"
	info.mu.Unlock()

}
