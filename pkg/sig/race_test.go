//go:build race

package sig

// raceEnabled skips test steps that race inside pion itself under -race.
const raceEnabled = true
