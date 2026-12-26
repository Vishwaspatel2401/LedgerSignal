package demo

import (
	"time"

	"ledgersignal/ingestion/internal/plaidclient"
)

// The demo customer's habits. Descriptions are written the way a bank writes
// them, and Plaid works out the merchant and category.
var weekly = map[time.Weekday][]purchase{
	time.Monday:    {{5.75, "STARBUCKS STORE 2291"}, {31.40, "AMAZON MKTPLACE PMTS"}},
	time.Tuesday:   {{18.20, "UBER TRIP"}, {11.25, "DOLLAR TREE 0388"}},
	time.Wednesday: {{54.10, "TRADER JOES 412"}, {6.10, "STARBUCKS STORE 2291"}},
	time.Thursday:  {{14.85, "CHIPOTLE ONLINE"}, {16.90, "UBER TRIP"}},
	time.Friday:    {{42.60, "OLIVE GARDEN 1187"}, {24.75, "TARGET T-1234"}},
	time.Saturday:  {{71.35, "WHOLE FOODS MARKET"}, {13.50, "AMC THEATRES 0412"}},
	time.Sunday:    {{47.30, "SHELL OIL 5729"}, {38.60, "WALMART SUPERCENTER 1822"}},
}

var monthly = map[int]purchase{ // by day of the month
	1:  {1450, "RENT PAYMENT - OAKWOOD APARTMENTS"},
	5:  {15.49, "NETFLIX.COM"},
	12: {89.99, "COMCAST CABLE"},
	20: {38.25, "CVS PHARMACY"},
}

// Every suspiciousEvery days there's one purchase far above what this customer
// spends. Every cardTestEvery-th time, small charges come first on the same
// day: what someone with a stolen card does to see if it works.
//
// The risk rules get used to anything that happens often: each large purchase
// raises the average the next one is compared with, and one the account has
// paid the same merchant before isn't flagged (decision 74). So these are rare,
// are in categories the customer also makes small purchases in, and come back
// with amounts more than 20% apart. Simulated with the real rules, all of them
// are flagged for the demo item's first 20 weeks, its 60 days of history
// included, and about 4 in 10 after that. docs/deploy.md says how to start over.
const (
	suspiciousEvery = 4
	cardTestEvery   = 3
)

var suspicious = []purchase{
	{1899, "BEST BUY 00014832"},
	{1450, "TOTAL WINE AND MORE"},
	{1650, "APPLE STORE R210"},
	{1780, "LOUIS VUITTON"},
	{1520, "STUBHUB TICKETS"},
	{1990, "NEWEGG.COM"},
	{1740, "NORDSTROM 0023"},
	{1380, "RUTHS CHRIS STEAK HOUSE"},
	{1830, "GAMESTOP 5521"},
	{1960, "GUCCI"},
	{1290, "DOORDASH"},
	{1870, "TIFFANY AND CO"},
}

var scales = []float64{1, 1.3, 1.7}

var cardTests = []purchase{{1.00, "EBAY"}, {2.49, "EBAY"}, {4.99, "EBAY"}}

type purchase struct {
	amount      float64 // positive is money out, as Plaid has it
	description string
}

// epoch is any fixed day: the counts below start from it.
var epoch = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC) // a Friday

// Day is everything the demo customer did on one day. It depends only on the
// date, so a day that was missed can be filled in later exactly as it would
// have been. Never empty, and never more than Plaid takes in one call.
func Day(day time.Time) []plaidclient.CustomSandboxTransaction {
	n := int(day.Sub(epoch).Hours() / 24)

	purchases := append([]purchase(nil), weekly[day.Weekday()]...)
	// Amounts drift a little from week to week, as real ones do.
	for i := range purchases {
		purchases[i].amount = cents(purchases[i].amount * (0.85 + 0.05*float64((n/7+i)%7)))
	}
	if p, ok := monthly[day.Day()]; ok {
		purchases = append(purchases, p)
	}
	if n%14 == 0 {
		purchases = append(purchases, purchase{-2850, "NORTHWIND LLC PAYROLL DIRECT DEP"})
	}
	if n%suspiciousEvery == 0 {
		turn := n / suspiciousEvery
		if turn%cardTestEvery == 0 {
			purchases = append(purchases, cardTests...)
		}
		p := suspicious[turn%len(suspicious)]
		p.amount = cents(p.amount * scales[turn/len(suspicious)%len(scales)])
		purchases = append(purchases, p)
	}

	date := day.Format(time.DateOnly)
	transactions := make([]plaidclient.CustomSandboxTransaction, len(purchases))
	for i, p := range purchases {
		transactions[i] = plaidclient.CustomSandboxTransaction{
			DateTransacted: date, DatePosted: date, Amount: p.amount, Description: p.description,
		}
	}
	return transactions
}

func cents(amount float64) float64 { return float64(int(amount*100+0.5)) / 100 }
