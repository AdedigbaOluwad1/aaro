package job

type State int

const (
	Pending State = iota
	Running
	Succeeded
	Failed
)
