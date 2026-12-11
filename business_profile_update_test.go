package whatsmeow

import (
	"context"
	"errors"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func TestBusinessProfileUpdateValidationBeforeNetwork(t *testing.T) {
	address := "test"
	rangeDay := types.BusinessHoursConfig{DayOfWeek: "mon", Mode: "specific_hours", OpenTime: "540", CloseTime: "1080"}
	cases := []struct {
		name   string
		update types.BusinessProfileUpdate
	}{
		{"empty", types.BusinessProfileUpdate{}},
		{"mixed", types.BusinessProfileUpdate{Hours: &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai", Days: []types.BusinessHoursConfig{rangeDay, {DayOfWeek: "tue", Mode: "appointment_only"}}}}},
		{"bad zone", types.BusinessProfileUpdate{Hours: &types.BusinessHoursUpdate{TimeZone: "not/a/zone", Days: []types.BusinessHoursConfig{rangeDay}}}},
		{"empty hours", types.BusinessProfileUpdate{Hours: &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai"}}},
		{"overlap", types.BusinessProfileUpdate{Address: &address, Hours: &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai", Days: []types.BusinessHoursConfig{rangeDay, rangeDay}}}},
		{"half range", types.BusinessProfileUpdate{Hours: &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai", Days: []types.BusinessHoursConfig{{DayOfWeek: "mon", Mode: "specific_hours", OpenTime: "0"}}}}},
		{"24h with times", types.BusinessProfileUpdate{Hours: &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai", Days: []types.BusinessHoursConfig{{DayOfWeek: "mon", Mode: "open_24h", OpenTime: "0", CloseTime: "1439"}}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A zero client cannot send IQs. Invalid input must fail before using it.
			err := (&Client{}).UpdateBusinessProfile(context.Background(), tc.update)
			if !errors.Is(err, ErrInvalidBusinessProfileUpdate) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestBusinessProfileDeltaOmitsUnchangedFields(t *testing.T) {
	address := "美国"
	node, err := buildBusinessProfileUpdate(types.BusinessProfileUpdate{Address: &address})
	if err != nil || node.Attrs["v"] != "3" || node.Attrs["mutation_type"] != "delta" || len(node.GetChildren()) != 1 || node.GetChildren()[0].Tag != "address" {
		t.Fatalf("bad address delta: %+v %v", node, err)
	}
	h := &types.BusinessHoursUpdate{TimeZone: "Asia/Shanghai", Note: "preserve", Days: []types.BusinessHoursConfig{{DayOfWeek: "mon", Mode: "specific_hours", OpenTime: "0", CloseTime: "1020"}, {DayOfWeek: "tue", Mode: "specific_hours", OpenTime: "540", CloseTime: "1080"}}}
	node, err = buildBusinessProfileUpdate(types.BusinessProfileUpdate{Hours: h})
	if err != nil {
		t.Fatal(err)
	}
	hours := node.GetChildByTag("business_hours")
	if len(node.GetChildren()) != 1 || hours.Attrs["timezone"] != "Asia/Shanghai" || hours.GetChildren()[1].Attrs["open_time"] != "0" {
		t.Fatalf("bad hours delta: %+v", node)
	}
	if string(hours.GetChildByTag("business_hours_note").Content.([]byte)) != "preserve" {
		t.Fatal("lost note")
	}
	for _, mode := range []string{"open_24h", "appointment_only"} {
		h.Days = []types.BusinessHoursConfig{{DayOfWeek: "fri", Mode: mode}}
		if _, err = buildBusinessProfileUpdate(types.BusinessProfileUpdate{Hours: h}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBusinessProfileReadsVersionAndHoursNote(t *testing.T) {
	node := &waBinary.Node{Tag: "business_profile", Content: []waBinary.Node{{Tag: "profile", Attrs: waBinary.Attrs{"jid": types.NewJID("123", types.DefaultUserServer), "tag": "v1"}, Content: []waBinary.Node{{Tag: "business_hours", Attrs: waBinary.Attrs{"timezone": "Asia/Shanghai"}, Content: []waBinary.Node{{Tag: "business_hours_note", Content: []byte("note")}}}}}}}
	profiles := node.Content.([]waBinary.Node)
	profiles[0].Content = append(profiles[0].GetChildren(), waBinary.Node{Tag: "biz_identity_info", Attrs: waBinary.Attrs{"display_name": "Business Name"}})
	p, err := (&Client{}).parseBusinessProfile(node)
	if err != nil || p.VersionTag != "v1" || p.BusinessHoursNote != "note" || p.BusinessIdentityName != "Business Name" {
		t.Fatalf("lost metadata: %+v %v", p, err)
	}
}
