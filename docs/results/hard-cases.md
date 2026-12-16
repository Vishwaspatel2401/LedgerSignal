# Hard cases for the risk rules

Run on 2026-12-16 against rules version 2. The cases are in
`intelligence/tests/test_hard_cases.py` and run in CI.

Each one is added to a made-up account with 180 days of ordinary spending, then scored by the real
rules. The right answers were written down before the first run, and none were changed afterwards.
"Without the repeat rule" is the same code with the repeat-payment check (decision 74) turned off.

| | Without the repeat rule | Version 2 |
|---|---|---|
| Fraud flagged | 7 of 10 | **6 of 10** |
| Normal spending left alone | 3 of 10 | **5 of 10** |

So the repeat-payment rule fixed two false alarms here and lost one fraud case.

## Fraud

| Case | Flagged? | If not, why |
|---|---|---|
| Large purchase at a new shop | Yes | |
| Same charge again 2 days later | Yes | |
| Same charge again 30 days later | **No** | Looks like a monthly bill. Flagged without the repeat rule |
| Rent charged again 2 days later | **No** | A normal amount for its category, and no rule looks for duplicates |
| Rent jumps from 1,400 to 2,500 | Yes | |
| Small test charges, then a large one | Yes | |
| Six small charges in one day | Yes | |
| One 150 charge a day for five days | **No** | Each is under 3x the average, and no rule adds up several days |
| One ordinary-sized charge at a new shop | **No** | Nothing about it stands out |
| First transfer out, 2,000 | Yes | |

## Normal spending

| Case | Left alone? | If not, why |
|---|---|---|
| Monthly rent | Yes | |
| Rent rises by 5% | Yes | |
| Electricity doubles in winter | Yes | |
| Loan payment, third month | Yes | Flagged without the repeat rule |
| Yearly insurance, last year's bill known | Yes | Flagged without the repeat rule |
| Yearly insurance, seen for the first time | **No** | No earlier bill to compare it with |
| Weekly childcare, second week | **No** | The earlier payment is under 20 days old |
| Groceries for a party | **No** | Coffees and groceries share one average |
| Five small purchases on a shopping day | **No** | Five in a day is the limit, whatever they cost |
| Yearly bonus | **No** | Money in is judged like money out |

## Reading this

- These are 20 hand-picked cases, chosen to be difficult. The counts aren't precision or recall, and
  they don't say how often each case happens.
- Rent stays quiet here even without the repeat rule, because this account has enough rent and
  electricity payments for 1,400 to be normal in that category. The repeat rule matters for
  accounts with a short history, and for large bills in a category with few other payments.
