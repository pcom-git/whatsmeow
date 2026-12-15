package types

// BusinessProfileUpdate is a delta of the authenticated account's public
// business profile. Nil fields remain unchanged. This is not a quick_reply edit.
type BusinessProfileUpdate struct {
	Address *string
	Hours   *BusinessHoursUpdate
}

// BusinessHoursUpdate replaces the complete weekly schedule. Omitted days are
// closed. Preserve an existing Note when replacing a previously read schedule.
type BusinessHoursUpdate struct {
	TimeZone string
	Days     []BusinessHoursConfig
	Note     string
}
