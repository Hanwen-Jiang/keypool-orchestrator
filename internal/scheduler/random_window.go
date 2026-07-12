package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type QuietHoursConfig struct {
	Start    string `json:"start"`
	End      string `json:"end"`
	TimeZone string `json:"timeZone"`
}

type RandomWindowConfig struct {
	MinimumDelay time.Duration     `json:"minimumDelay"`
	MaximumDelay time.Duration     `json:"maximumDelay"`
	Concurrency  int               `json:"concurrency"`
	QuietHours   *QuietHoursConfig `json:"quietHours,omitempty"`
	StockTarget  *int              `json:"stockTarget,omitempty"`
}

func validateRandomWindowConfig(config RandomWindowConfig) error {
	if config.MinimumDelay <= 0 || config.MaximumDelay < config.MinimumDelay {
		return fmt.Errorf("random window delays must be positive and ordered")
	}
	if config.Concurrency < 1 {
		return fmt.Errorf("random window concurrency must be positive")
	}
	if config.StockTarget != nil && *config.StockTarget < 0 {
		return fmt.Errorf("random window stock target cannot be negative")
	}
	if config.QuietHours != nil {
		start, err := parseClockMinutes(config.QuietHours.Start)
		if err != nil {
			return fmt.Errorf("parse quiet-hours start: %w", err)
		}
		end, err := parseClockMinutes(config.QuietHours.End)
		if err != nil {
			return fmt.Errorf("parse quiet-hours end: %w", err)
		}
		if start == end {
			return fmt.Errorf("quiet-hours start and end must differ")
		}
		if strings.TrimSpace(config.QuietHours.TimeZone) == "" {
			return fmt.Errorf("quiet-hours timezone is required")
		}
		if _, err := time.LoadLocation(config.QuietHours.TimeZone); err != nil {
			return fmt.Errorf("load quiet-hours timezone: %w", err)
		}
	}
	return nil
}

func (runner *Runner) nextRandomRun(anchor time.Time, config RandomWindowConfig) time.Time {
	span := config.MaximumDelay - config.MinimumDelay
	delay := config.MinimumDelay
	if span > 0 {
		runner.randomMutex.Lock()
		delay += time.Duration(runner.random.Int63n(int64(span) + 1))
		runner.randomMutex.Unlock()
	}
	return adjustForQuietHours(anchor.Add(delay), config.QuietHours)
}

func adjustForQuietHours(value time.Time, quiet *QuietHoursConfig) time.Time {
	if quiet == nil {
		return value
	}
	location, _ := time.LoadLocation(quiet.TimeZone)
	local := value.In(location)
	start, _ := parseClockMinutes(quiet.Start)
	end, _ := parseClockMinutes(quiet.End)
	minute := local.Hour()*60 + local.Minute()
	inside := false
	endDayOffset := 0
	if start < end {
		inside = minute >= start && minute < end
	} else if minute >= start {
		inside = true
		endDayOffset = 1
	} else if minute < end {
		inside = true
	}
	if !inside {
		return value
	}
	endHour := end / 60
	endMinute := end % 60
	localEnd := time.Date(
		local.Year(),
		local.Month(),
		local.Day()+endDayOffset,
		endHour,
		endMinute,
		0,
		0,
		location,
	)
	return localEnd.UTC()
}

func inQuietHours(value time.Time, quiet *QuietHoursConfig) (bool, time.Time) {
	if quiet == nil {
		return false, value
	}
	adjusted := adjustForQuietHours(value, quiet)
	return !adjusted.Equal(value), adjusted
}

func parseClockMinutes(value string) (int, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 2 || len(parts[0]) != 2 || len(parts[1]) != 2 {
		return 0, fmt.Errorf("clock value must use HH:MM")
	}
	hour, hourErr := strconv.Atoi(parts[0])
	minute, minuteErr := strconv.Atoi(parts[1])
	if hourErr != nil || minuteErr != nil || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, fmt.Errorf("clock value must use a valid 24-hour time")
	}
	return hour*60 + minute, nil
}
