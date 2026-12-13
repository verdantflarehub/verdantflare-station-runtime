package scheduler

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Exclusive card holds (station.gpu_card_holds) are owned by internal/leasemgmt.
// The scheduler only reads them at admission time: a card under a hold accepts
// task leases from the holder app alone, and the holder app is steered onto its
// held card. Bind, heartbeat and reclaim rules for task leases are unchanged.

const (
	HoldBlockingReason     = "card_held_exclusive"
	HoldHolderPinnedReason = "holder_pinned_to_held_card"
)

// HoldOpenStates are the hold states during which the card is closed to other apps
// (the barrier starts when a hold enters "waiting").
var HoldOpenStates = []string{"waiting", "active", "ending"}

type openCardHold struct {
	HoldID      string
	GPUUUID     string
	HolderAppID string
	State       string
}

type cardHoldBlock struct {
	Reason string
	HoldID string
}

// holdGate is the admission view of open holds for one requesting app.
type holdGate struct {
	holds    []openCardHold
	foreign  map[string]string // gpu -> hold id held by another app
	own      map[string]string // gpu -> hold id held by the requester
	ownAnyID string
}

func newHoldGate(holds []openCardHold, holderAppID string) holdGate {
	g := holdGate{holds: holds, foreign: map[string]string{}, own: map[string]string{}}
	for _, h := range holds {
		// An ending hold closes the card to everyone, the holder included, until it is reclaimed.
		if h.HolderAppID == holderAppID && h.State != "ending" {
			g.own[h.GPUUUID] = h.HoldID
			if g.ownAnyID == "" || h.HoldID < g.ownAnyID {
				g.ownAnyID = h.HoldID
			}
			continue
		}
		g.foreign[h.GPUUUID] = h.HoldID
	}
	return g
}

// block reports whether the card is unavailable to the requester and why.
func (g holdGate) block(gpuUUID string) (cardHoldBlock, bool) {
	if _, mine := g.own[gpuUUID]; mine {
		return cardHoldBlock{}, false
	}
	if id, held := g.foreign[gpuUUID]; held {
		return cardHoldBlock{Reason: HoldBlockingReason, HoldID: id}, true
	}
	if len(g.own) > 0 {
		return cardHoldBlock{Reason: HoldHolderPinnedReason, HoldID: g.ownAnyID}, true
	}
	return cardHoldBlock{}, false
}

// loadHoldGate reads open holds inside the admission transaction (cards already locked).
// A missing holds table (older schema) disables the gate instead of failing admission.
func loadHoldGate(ctx context.Context, tx pgx.Tx, stationID, holderAppID string) (holdGate, error) {
	// Probe first: a failed query would abort the surrounding admission transaction.
	var present bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('station.gpu_card_holds') IS NOT NULL`).Scan(&present); err != nil {
		return holdGate{}, err
	}
	if !present {
		return newHoldGate(nil, holderAppID), nil
	}
	rows, err := tx.Query(ctx, `
		SELECT hold_id::text, gpu_uuid, holder_app_id, state
		  FROM station.gpu_card_holds
		 WHERE station_id = $1 AND state = ANY($2)`, stationID, HoldOpenStates)
	if err != nil {
		return holdGate{}, err
	}
	defer rows.Close()
	var holds []openCardHold
	for rows.Next() {
		var h openCardHold
		if err := rows.Scan(&h.HoldID, &h.GPUUUID, &h.HolderAppID, &h.State); err != nil {
			return holdGate{}, err
		}
		holds = append(holds, h)
	}
	if err := rows.Err(); err != nil {
		return holdGate{}, err
	}
	return newHoldGate(holds, holderAppID), nil
}

// forApp evaluates the same open holds for another requesting app.
func (g holdGate) forApp(app string) holdGate { return newHoldGate(g.holds, app) }

func holdGateLoader(g holdGate) func(string) holdGate { return g.forApp }

// holdOpenCandidates drops cards that the hold gate closes to the requester.
func holdOpenCandidates(cards []*cardLockState, g holdGate) []*cardLockState {
	out := make([]*cardLockState, 0, len(cards))
	for _, c := range cards {
		if _, closed := g.block(c.GPUUUID); !closed {
			out = append(out, c)
		}
	}
	return out
}
