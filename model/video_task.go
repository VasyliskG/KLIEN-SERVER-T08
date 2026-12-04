// Package model описує повідомлення, якими обмінюються Producer та Worker.
package model

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// VideoTask — завдання на підготовку HLS-потоку для вхідного відеофайлу.
type VideoTask struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}

// SupportedResolutions — роздільні здатності, які вміє обробляти Worker.
var SupportedResolutions = map[string]bool{
	"360p":  true,
	"480p":  true,
	"720p":  true,
	"1080p": true,
}

// ErrUnsupportedResolution повертається, якщо вказано невідому роздільну здатність.
var ErrUnsupportedResolution = errors.New("unsupported resolution")

// NewVideoTask створює завдання з новим UUID та поточною міткою часу.
func NewVideoTask(filename, resolution string) VideoTask {
	return VideoTask{
		ID:         uuid.NewString(),
		Filename:   filename,
		Resolution: resolution,
		CreatedAt:  time.Now().UTC(),
	}
}

// Validate перевіряє бізнес-правила завдання.
func (t VideoTask) Validate() error {
	if _, err := uuid.Parse(t.ID); err != nil {
		return fmt.Errorf("invalid task id %q: %w", t.ID, err)
	}
	if strings.TrimSpace(t.Filename) == "" {
		return errors.New("filename is empty")
	}
	if !SupportedResolutions[t.Resolution] {
		return fmt.Errorf("%w: %q", ErrUnsupportedResolution, t.Resolution)
	}
	return nil
}
