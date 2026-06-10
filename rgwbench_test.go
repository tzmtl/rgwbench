package main

import "testing"

func TestRenderTableUsesDynamicWidths(t *testing.T) {
	table := renderTable(
		"Average Thread Speed",
		[]string{"File Size", "1", "1000"},
		[][]string{
			{"1KB", "500B/s", "12.50MB/s"},
			{"1000KB", "1.25KB/s", "5.00GB/s"},
		},
	)

	want := "" +
		"Average Thread Speed\n" +
		"File Size         1       1000\n" +
		"---------  --------  ---------\n" +
		"1KB          500B/s  12.50MB/s\n" +
		"1000KB     1.25KB/s   5.00GB/s\n"

	if table != want {
		t.Fatalf("unexpected table:\n%s", table)
	}
}

func TestConvertFormatsMetricUnits(t *testing.T) {
	tests := []struct {
		name  string
		size  float64
		bits  bool
		round bool
		want  string
	}{
		{name: "bytes", size: 500, want: "500.00B"},
		{name: "kilobytes", size: 1500, want: "1.50KB"},
		{name: "rounded megabytes", size: 1250000, round: true, want: "1MB"},
		{name: "bits", size: 3000000, bits: true, want: "3.00Mb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, got := convert(tt.size, tt.bits, tt.round)
			if got != tt.want {
				t.Fatalf("convert() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseUploadSize(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{input: "64000", want: 64000},
		{input: "20k", want: 20000},
		{input: "20KB", want: 20000},
		{input: "2m", want: 2000000},
		{input: "1.5m", want: 1500000},
		{input: "4KiB", want: 4096},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, err := parseUploadSize(tt.input)
			if err != nil {
				t.Fatalf("parseUploadSize() returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("parseUploadSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestParseUploadSizeRejectsInvalidValues(t *testing.T) {
	tests := []string{"", "k", "0", "-1", "1.5b", "101m", "ten"}

	for _, input := range tests {
		t.Run(input, func(t *testing.T) {
			if got, err := parseUploadSize(input); err == nil {
				t.Fatalf("parseUploadSize() = %d, want error", got)
			}
		})
	}
}
