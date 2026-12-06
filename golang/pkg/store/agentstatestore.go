package store

import (
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"github.com/catchkvs/DurableAgentOrchestrator/golang/pkg/model"
)
 var db *gorm.DB
     db, err := gorm.Open(sqlite.Open("app.db"), &gorm.Config{})

func init() {
	// Open local SQLite file (use ":memory:" for in-memory testing)
	if err != nil {
		panic("failed to connect database")
	}

	// Automatically create/update the table schema
	db.AutoMigrate(&model.AgentState{})

	// Create
	db.Create(&model.AgentState{AgentId: 1, Type: "REASONING", Status: model.Working, Progress: "50%", Data: "Some data"})

}
func saveAgentState(agentState *AgentState) error {
	db.createag

}
