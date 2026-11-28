package util

import "go.mau.fi/util/jsontime"

func Now() jsontime.UnixMilli { return jsontime.UnixMilliNow() }
