package model

type AgentStatus int

const (
	Working AgentStatus = iota // 0
	Waiting                    // 1
	Error                      // 2
	Running                    // 3
)

type AgentState struct {
	Id       string
	Type     string
	Status   AgentStatus
	Progress string
	Data     string
}
