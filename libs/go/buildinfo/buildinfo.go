package buildinfo

import "runtime/debug"

func Version() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value[:min(len(setting.Value), 12)]
			}
		}
	}
	return "unknown"
}
