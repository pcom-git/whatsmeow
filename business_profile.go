package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // Validate IANA zones even in minimal runtime images.
	"unicode/utf8"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

var ErrInvalidBusinessProfileUpdate = errors.New("invalid business profile update")

// ValidateBusinessProfileUpdate validates the supported address and schedule
// subset. The Android Business App did not render mixed appointment/fixed-hour
// schedules consistently, so this API requires a single mode across the week.
func ValidateBusinessProfileUpdate(update types.BusinessProfileUpdate) error {
	invalid := func(reason string) error { return fmt.Errorf("%w: %s", ErrInvalidBusinessProfileUpdate, reason) }
	if update.Address == nil && update.Hours == nil {
		return invalid("empty delta")
	}
	if update.Address != nil && (!utf8.ValidString(*update.Address) || strings.TrimSpace(*update.Address) == "" || utf8.RuneCountInString(*update.Address) > 512 || strings.ContainsRune(*update.Address, 0)) {
		return invalid("address must contain 1 to 512 characters")
	}
	if update.Hours == nil {
		return nil
	}
	h := update.Hours
	if h.TimeZone == "" || h.TimeZone == "Local" {
		return invalid("timezone must be an explicit IANA zone")
	}
	if _, err := time.LoadLocation(h.TimeZone); err != nil {
		return invalid("unknown timezone")
	}
	if len(h.Days) == 0 || len(h.Days) > 14 {
		return invalid("schedule must contain 1 to 14 ranges")
	}
	if !utf8.ValidString(h.Note) || utf8.RuneCountInString(h.Note) > 1024 || strings.ContainsRune(h.Note, 0) {
		return invalid("invalid hours note")
	}
	ranges := make(map[string][][2]int)
	for _, day := range h.Days {
		switch day.DayOfWeek {
		case "mon", "tue", "wed", "thu", "fri", "sat", "sun":
		default:
			return invalid("unknown day_of_week")
		}
		if day.Mode != h.Days[0].Mode {
			return invalid("mixed business-hour modes are not supported")
		}
		switch day.Mode {
		case "specific_hours":
			open, e1 := strconv.Atoi(day.OpenTime)
			close, e2 := strconv.Atoi(day.CloseTime)
			if e1 != nil || e2 != nil || strconv.Itoa(open) != day.OpenTime || strconv.Itoa(close) != day.CloseTime || open < 0 || close > 1439 || open >= close {
				return invalid("ranges must be within one day, in minutes 0..1439, with open < close")
			}
			ranges[day.DayOfWeek] = append(ranges[day.DayOfWeek], [2]int{open, close})
		case "open_24h", "appointment_only":
			if day.OpenTime != "" || day.CloseTime != "" || len(ranges[day.DayOfWeek]) > 0 {
				return invalid("unexpected time or repeated day")
			}
			ranges[day.DayOfWeek] = append(ranges[day.DayOfWeek], [2]int{})
		default:
			return invalid("unknown business-hour mode")
		}
	}
	for _, list := range ranges {
		sort.Slice(list, func(i, j int) bool { return list[i][0] < list[j][0] })
		for i := 1; i < len(list); i++ {
			if list[i][0] < list[i-1][1] {
				return invalid("overlapping time ranges")
			}
		}
	}
	return nil
}

func buildBusinessProfileUpdate(update types.BusinessProfileUpdate) (waBinary.Node, error) {
	if err := ValidateBusinessProfileUpdate(update); err != nil {
		return waBinary.Node{}, err
	}
	children := make([]waBinary.Node, 0, 2)
	if update.Address != nil {
		children = append(children, waBinary.Node{Tag: "address", Content: []byte(*update.Address)})
	}
	if h := update.Hours; h != nil {
		configs := make([]waBinary.Node, 0, len(h.Days)+1)
		if h.Note != "" {
			configs = append(configs, waBinary.Node{Tag: "business_hours_note", Content: []byte(h.Note)})
		}
		for _, d := range h.Days {
			attrs := waBinary.Attrs{"day_of_week": d.DayOfWeek, "mode": d.Mode}
			if d.Mode == "specific_hours" {
				attrs["open_time"] = d.OpenTime
				attrs["close_time"] = d.CloseTime
			}
			configs = append(configs, waBinary.Node{Tag: "business_hours_config", Attrs: attrs})
		}
		children = append(children, waBinary.Node{Tag: "business_hours", Attrs: waBinary.Attrs{"timezone": h.TimeZone}, Content: configs})
	}
	return waBinary.Node{Tag: "business_profile", Attrs: waBinary.Attrs{"v": "3", "mutation_type": "delta"}, Content: children}, nil
}

// UpdateBusinessProfile updates this authenticated account's actual public
// address or complete weekly schedule, not an independent quick reply text.
// An acknowledgement alone does not confirm primary-phone UI synchronization.
// On an uncertain result, read the current profile before retrying. This method
// deliberately disables automatic retries; it has no upstream CAS guarantee.
func (cli *Client) UpdateBusinessProfile(ctx context.Context, update types.BusinessProfileUpdate) error {
	if cli == nil {
		return ErrClientIsNil
	}
	node, err := buildBusinessProfileUpdate(update)
	if err != nil {
		return err
	}
	_, err = cli.sendIQ(ctx, infoQuery{Type: iqSet, To: types.ServerJID, Namespace: "w:biz", NoRetry: true, Content: []waBinary.Node{node}})
	return err
}
