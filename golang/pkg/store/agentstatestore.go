package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/catchkvs/DurableAgentOrchestrator/golang/pkg/model"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// maxMutateRetries bounds how often Mutate retries after a version conflict.
const maxMutateRetries = 5

// Store is an AgentStateStore backed by SQLite via GORM. It is safe for
// concurrent use.
type Store struct {
	db *gorm.DB
}

// FileDSN returns a DSN for an on-disk database with sensible pragmas:
// WAL journaling, a 5s busy timeout, and foreign keys on.
func FileDSN(path string) string {
	return "file:" + path + "?_busy_timeout=5000&_journal_mode=WAL&_foreign_keys=on"
}

// Open connects to SQLite using dsn (see FileDSN; "file::memory:?cache=shared"
// works for tests) and migrates the schema.
func Open(dsn string) (*Store, error) {
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{
		Logger:         logger.Default.LogMode(logger.Warn),
		NowFunc:        func() time.Time { return time.Now().UTC() },
		TranslateError: true, // map driver errors to gorm.ErrDuplicatedKey etc.
	})
	if err != nil {
		return nil, fmt.Errorf("agentstate: open: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("agentstate: get sql.DB: %w", err)
	}
	// SQLite allows a single writer; one connection avoids "database is locked"
	// errors and keeps in-memory databases alive. Raise it if you need
	// concurrent readers on a WAL file database.
	sqlDB.SetMaxOpenConns(1)

	if err := db.AutoMigrate(&model.AgentState{}, &model.AgentCheckpoint{}); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("agentstate: migrate: %w", err)
	}
	return &Store{db: db}, nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

// Create inserts a new agent state with Version 1.
// It returns ErrAlreadyExists if the agent already has state.
func (s *Store) Create(ctx context.Context, st *model.AgentState) error {
	if st.AgentID == "" {
		return errors.New("agentstate: AgentID is required")
	}
	if st.Status == "" {
		st.Status = model.StatusIdle
	}
	if st.Data == nil {
		st.Data = map[string]any{}
	}
	st.Version = 1

	err := s.db.WithContext(ctx).Create(st).Error
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return ErrAlreadyExists
	}
	return err
}

// Get returns the current state of an agent, or ErrNotFound.
func (s *Store) Get(ctx context.Context, agentID string) (*model.AgentState, error) {
	var st model.AgentState
	err := s.db.WithContext(ctx).First(&st, "agent_id = ?", agentID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &st, nil
}

// Save updates an existing agent state using optimistic locking. st.Version
// must be the version you last read; on success it is incremented in place.
// It returns ErrNotFound if the agent does not exist and ErrVersionConflict
// if someone else saved in the meantime.
func (s *Store) Save(ctx context.Context, st *model.AgentState) error {
	if st.Data == nil {
		st.Data = map[string]any{}
	}
	next := &model.AgentState{
		Status:    st.Status,
		Data:      st.Data,
		Version:   st.Version + 1,
		UpdatedAt: time.Now().UTC(),
	}

	res := s.db.WithContext(ctx).
		Model(&model.AgentState{}).
		Where("agent_id = ? AND version = ?", st.AgentID, st.Version).
		Select("Status", "Data", "Version", "UpdatedAt").
		Updates(next)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		var count int64
		if err := s.db.WithContext(ctx).Model(&model.AgentState{}).
			Where("agent_id = ?", st.AgentID).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			return ErrNotFound
		}
		return ErrVersionConflict
	}

	st.Version = next.Version
	st.UpdatedAt = next.UpdatedAt
	return nil
}

// Mutate loads the agent's state (creating a fresh idle one if none exists),
// applies fn, and saves the result. It retries on version conflicts, so fn
// may be called more than once and must not have side effects outside the
// state it is given.
func (s *Store) Mutate(ctx context.Context, agentID string, fn func(*model.AgentState) error) (*model.AgentState, error) {
	for attempt := 0; attempt < maxMutateRetries; attempt++ {
		st, err := s.Get(ctx, agentID)
		isNew := errors.Is(err, ErrNotFound)
		if isNew {
			st = &model.AgentState{AgentID: agentID, Status: model.StatusIdle, Data: map[string]any{}}
		} else if err != nil {
			return nil, err
		}

		if err := fn(st); err != nil {
			return nil, err
		}

		if isNew {
			err = s.Create(ctx, st)
		} else {
			err = s.Save(ctx, st)
		}
		switch {
		case err == nil:
			return st, nil
		case errors.Is(err, ErrVersionConflict), errors.Is(err, ErrAlreadyExists):
			continue // lost a race; reload and try again
		default:
			return nil, err
		}
	}
	return nil, ErrVersionConflict
}

// SetStatus is a convenience wrapper around Mutate.
func (s *Store) SetStatus(ctx context.Context, agentID string, status model.Status) error {
	_, err := s.Mutate(ctx, agentID, func(st *model.AgentState) error {
		st.Status = status
		return nil
	})
	return err
}

// ListOptions filters and pages List results.
type ListOptions struct {
	Status model.Status // empty = any status
	Limit  int          // 0 = no limit
	Offset int
}

// List returns agent states, most recently updated first.
func (s *Store) List(ctx context.Context, opts ListOptions) ([]model.AgentState, error) {
	q := s.db.WithContext(ctx).Order("updated_at DESC, agent_id ASC")
	if opts.Status != "" {
		q = q.Where("status = ?", opts.Status)
	}
	if opts.Limit > 0 {
		q = q.Limit(opts.Limit)
	}
	if opts.Offset > 0 {
		q = q.Offset(opts.Offset)
	}
	var out []model.AgentState
	if err := q.Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}

// Delete removes an agent's state and all of its checkpoints.
// It returns ErrNotFound if the agent has no state.
func (s *Store) Delete(ctx context.Context, agentID string) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Delete(&model.AgentCheckpoint{}, "agent_id = ?", agentID).Error; err != nil {
			return err
		}
		res := tx.Delete(&model.AgentState{}, "agent_id = ?", agentID)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// Checkpoint snapshots the agent's current state and returns the snapshot.
func (s *Store) Checkpoint(ctx context.Context, agentID string) (*model.AgentCheckpoint, error) {
	var cp *model.AgentCheckpoint
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var st model.AgentState
		if err := tx.First(&st, "agent_id = ?", agentID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}
		cp = &model.AgentCheckpoint{
			AgentID: st.AgentID,
			Version: st.Version,
			Status:  st.Status,
			Data:    st.Data,
		}
		return tx.Create(cp).Error
	})
	if err != nil {
		return nil, err
	}
	return cp, nil
}

// ListCheckpoints returns an agent's checkpoints, newest first.
// limit <= 0 returns all of them.
func (s *Store) ListCheckpoints(ctx context.Context, agentID string, limit int) ([]model.AgentCheckpoint, error) {
	q := s.db.WithContext(ctx).Where("agent_id = ?", agentID).Order("id DESC")
	if limit > 0 {
		q = q.Limit(limit)
	}
	var out []model.AgentCheckpoint
	if err := q.Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}

// Restore sets the agent's status and data back to those of a checkpoint.
// The agent's Version keeps increasing; history is never rewritten.
func (s *Store) Restore(ctx context.Context, checkpointID uint) (*model.AgentState, error) {
	var cp model.AgentCheckpoint
	err := s.db.WithContext(ctx).First(&cp, checkpointID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s.Mutate(ctx, cp.AgentID, func(st *model.AgentState) error {
		st.Status = cp.Status
		st.Data = cp.Data
		return nil
	})
}
