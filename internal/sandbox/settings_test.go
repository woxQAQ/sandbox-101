package sandbox

import "testing"

type fenceCase struct {
	name           string
	settings       Settings
	fenced         bool
	epoch          string
	wantRebindProg bool
	wantHardFenced bool
	wantNeedsRebnd bool
}

var settingsFenceCases = []fenceCase{
	{
		name: "unfenced matching epoch",
		settings: Settings{
			ActiveEpoch: "e1",
		},
		fenced:         false,
		epoch:          "e1",
		wantRebindProg: false,
		wantHardFenced: false,
		wantNeedsRebnd: false,
	},
	{
		name: "unfenced stale epoch",
		settings: Settings{
			ActiveEpoch: "e0",
		},
		fenced:         false,
		epoch:          "e1",
		wantRebindProg: false,
		wantHardFenced: false,
		wantNeedsRebnd: true,
	},
	{
		name: "rebind in progress even with matching epoch and fenced",
		settings: Settings{
			ActiveEpoch: "e1",
			FenceReason: FenceReasonRebindInProgress,
		},
		fenced:         true,
		epoch:          "e1",
		wantRebindProg: true,
		wantHardFenced: false,
		wantNeedsRebnd: true,
	},
	{
		name: "hard fence uncertain capture blocks rebind",
		settings: Settings{
			ActiveEpoch: "e0",
			FenceReason: FenceReasonUncertainCapture,
		},
		fenced:         true,
		epoch:          "e1",
		wantRebindProg: false,
		wantHardFenced: true,
		wantNeedsRebnd: false,
	},
	{
		name: "hard fence configure failed blocks rebind",
		settings: Settings{
			ActiveEpoch: "e0",
			FenceReason: FenceReasonConfigureFailed,
		},
		fenced:         true,
		epoch:          "e1",
		wantRebindProg: false,
		wantHardFenced: true,
		wantNeedsRebnd: false,
	},
	{
		name: "fenced with empty reason is fail-closed hard fence",
		settings: Settings{
			ActiveEpoch: "e0",
			FenceReason: "",
		},
		fenced:         true,
		epoch:          "e1",
		wantRebindProg: false,
		wantHardFenced: true,
		wantNeedsRebnd: false,
	},
}

func TestSettingsFenceHelpers(t *testing.T) {
	for _, tc := range settingsFenceCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.settings.RebindInProgress(); got != tc.wantRebindProg {
				t.Fatalf("RebindInProgress() = %v, want %v", got, tc.wantRebindProg)
			}
			if got := tc.settings.HardFenced(tc.fenced); got != tc.wantHardFenced {
				t.Fatalf("HardFenced(%v) = %v, want %v", tc.fenced, got, tc.wantHardFenced)
			}
			if got := tc.settings.NeedsRebind(tc.fenced, tc.epoch); got != tc.wantNeedsRebnd {
				t.Fatalf("NeedsRebind(%v, %q) = %v, want %v", tc.fenced, tc.epoch, got, tc.wantNeedsRebnd)
			}
		})
	}
}
