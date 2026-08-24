package failover

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testSettleParams() TowerSettleParams {
	return TowerSettleParams{
		Enabled:        true,
		PollInterval:   5 * time.Millisecond,
		SettleDuration: 50 * time.Millisecond,
		MaxWait:        500 * time.Millisecond,
	}
}

func TestWaitForTowerSettle_StaticFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tower.bin")
	require.NoError(t, os.WriteFile(path, []byte("tower-content"), 0o644))

	params := testSettleParams()
	res, err := waitForTowerSettle(path, params)

	require.NoError(t, err)
	assert.False(t, res.timedOut)
	assert.Equal(t, 0, res.updatesSeen)
	assert.GreaterOrEqual(t, res.waited, params.SettleDuration)
	assert.Less(t, res.waited, params.MaxWait)
}

func TestWaitForTowerSettle_CapturesLateWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tower.bin")
	require.NoError(t, os.WriteFile(path, []byte("vote-368"), 0o644))

	// simulate the validator still voting after set-identity returned:
	// a couple of late tower writes, then quiet
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i, content := range []string{"vote-369", "vote-370"} {
			time.Sleep(time.Duration(20+20*i) * time.Millisecond)
			_ = os.WriteFile(path, []byte(content), 0o644)
		}
	}()

	res, err := waitForTowerSettle(path, testSettleParams())
	<-done

	require.NoError(t, err)
	assert.False(t, res.timedOut)
	assert.GreaterOrEqual(t, res.updatesSeen, 1, "late tower writes should be observed")

	// the snapshot the caller reads next must include the final write
	content, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	assert.Equal(t, "vote-370", string(content))
}

func TestWaitForTowerSettle_MaxWaitCapsEndlessWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tower.bin")
	require.NoError(t, os.WriteFile(path, []byte("initial"), 0o644))

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		i := 0
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				i++
				_ = os.WriteFile(path, []byte(time.Now().String()), 0o644)
			}
		}
	}()

	params := testSettleParams()
	res, err := waitForTowerSettle(path, params)
	close(stop)
	<-done

	require.NoError(t, err)
	assert.True(t, res.timedOut)
	assert.GreaterOrEqual(t, res.waited, params.MaxWait)
	// bounded: should return promptly after MaxWait, not spin forever
	assert.Less(t, res.waited, params.MaxWait+200*time.Millisecond)
}

func TestWaitForTowerSettle_MissingFile(t *testing.T) {
	_, err := waitForTowerSettle(filepath.Join(t.TempDir(), "nope.bin"), testSettleParams())
	assert.Error(t, err)
}
