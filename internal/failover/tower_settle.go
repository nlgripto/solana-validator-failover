package failover

import (
	"fmt"
	"os"
	"time"

	"github.com/zeebo/xxh3"
)

// TowerSettleParams controls how the active node waits for the validator to
// finish writing its tower file after the set-identity command returns.
//
// The validator's vote pipeline drains asynchronously: set-identity can return
// while the last vote or two are still being cast and persisted, so a tower
// file snapshotted immediately is behind the on-chain vote state. The new
// active node then proposes vote states the vote program rejects
// (ConfirmationRollBack/LockoutConflict) until every inherited tower entry
// rotates out — 31 slots of near-zero vote credits per failover.
type TowerSettleParams struct {
	Enabled        bool
	PollInterval   time.Duration
	SettleDuration time.Duration
	MaxWait        time.Duration
}

// towerSettleResult reports what happened during the settle wait
type towerSettleResult struct {
	waited      time.Duration
	updatesSeen int  // times the file content changed after the initial read
	timedOut    bool // MaxWait elapsed before the file went quiet
}

// waitForTowerSettle polls path until its content hash has been unchanged for
// SettleDuration, or MaxWait elapses. A timeout is not an error — shipping the
// latest snapshot is the pre-existing behavior and the cap only bounds the
// extra wait. A read error is returned so the caller can decide how to proceed.
func waitForTowerSettle(path string, params TowerSettleParams) (res towerSettleResult, err error) {
	hashFile := func() (uint64, error) {
		b, readErr := os.ReadFile(path)
		if readErr != nil {
			return 0, fmt.Errorf("failed to read tower file %s: %w", path, readErr)
		}
		return xxh3.Hash(b), nil
	}

	start := time.Now()
	lastHash, err := hashFile()
	if err != nil {
		return res, err
	}
	lastChange := start

	for {
		if time.Since(lastChange) >= params.SettleDuration {
			res.waited = time.Since(start)
			return res, nil
		}
		if time.Since(start) >= params.MaxWait {
			res.waited = time.Since(start)
			res.timedOut = true
			return res, nil
		}

		time.Sleep(params.PollInterval)

		hash, hashErr := hashFile()
		if hashErr != nil {
			res.waited = time.Since(start)
			return res, hashErr
		}
		if hash != lastHash {
			lastHash = hash
			lastChange = time.Now()
			res.updatesSeen++
		}
	}
}
