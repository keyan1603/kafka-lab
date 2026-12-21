# Ordering scenario, three real runs

200 customers, 600 events (order, payment, refund each), 3 partitions, acks=all.
Customers are read back by one consumer that was assigned all three partitions.

| Run | Sent without a key: customers read out of order | refund read before its payment | customers split over more than one partition | Keyed by customer: any of the three |
|---|---|---|---|---|
| 1 | 9 | 3 | 14 | 0 |
| 2 | 5 | 3 | 13 | 0 |
| 3 | 5 | 2 | 8 | 0 |

Without a key the numbers move from run to run because they depend on timing. With a key they are
zero every time, because one customer always maps to one partition.
