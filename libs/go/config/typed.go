package config

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

func Required(name string) (string, error) {
	value, err := Lookup(name, "")
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", errors.New(name + " is required")
	}
	return value, nil
}

func Duration(name, fallback string) (time.Duration, error) {
	value, err := Lookup(name, fallback)
	if err != nil {
		return 0, err
	}
	return ParseDuration(name, value)
}

func DurationRange(name, fallback string, min, max time.Duration) (time.Duration, error) {
	value, err := Duration(name, fallback)
	if err != nil {
		return 0, err
	}
	if value < min {
		return 0, fmt.Errorf("%s must be at least %s", name, min)
	}
	if max > 0 && value > max {
		return 0, fmt.Errorf("%s must be at most %s", name, max)
	}
	return value, nil
}

func IntRange(name, fallback string, min, max int64) (int64, error) {
	value, err := Lookup(name, fallback)
	if err != nil {
		return 0, err
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil || number < min || number > max {
		return 0, fmt.Errorf("%s must be from %d to %d", name, min, max)
	}
	return number, nil
}

func Bool(name, fallback string) (bool, error) {
	value, err := Lookup(name, fallback)
	if err != nil {
		return false, err
	}
	result, err := ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s: %w", name, err)
	}
	return result, nil
}

func List(name, fallback string) ([]string, error) {
	value, err := Lookup(name, fallback)
	if err != nil {
		return nil, err
	}
	items, err := ParseList(value)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return items, nil
}
