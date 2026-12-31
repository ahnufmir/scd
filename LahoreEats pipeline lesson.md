# How one noodle order becomes seven answers

This is your Project B, taught from zero. The order below is real: it sits in your own data kit as ORD-261123-00681. Press Next and follow it through your pipeline, one stop at a time.

00681

## A helper adds a label

At the same moment a **Lambda** function reads the same message. It knows only R150, so it looks into the newest restaurant list: a noodle house in DHA, Chinese food.

It writes both on the message, saves it, and adds one to the live chart for DHA.

restaurant_id

R150

area

DHA, from the list of 22 November

cuisine

Chinese

goes to

stream/enriched/

live metric

OrdersPlaced, area = DHA, +1

[Read the chapter](#live)

[Exam](#exam) [Why](#why) [Cloud](#cloud) [Map](#map) [Ingest](#ingest) [Store](#store) [Live path](#live) [Batch path](#batch) [Normalization](#normal) [History](#history) [Star schema](#star) [Answers](#answers) [Control](#control) [Dashboard](#board) [Code and SQL](#code) [Failures](#night) [Choices](#choices) [Weak points](#weak) [Long answer](#long) [Quiz](#quiz) [Viva](#viva) [Revision](#revise) [Glossary](#words)

## What the exam wants from you

Your manual says it in one sentence. In the final exam, the design-defense part is worth 15%, and in it you **explain your own pipeline, your normalization steps and your choices**. The examiner wants to see that the design lives in your head, and not only in your files.

So each chapter below has three layers. First the idea, in plain words. Then what your pipeline really does, with the names and numbers from your code and your evidence file. Then an exam answer that you can say aloud.

Go through the page three times:

1. Read straight through, only for the story.
2. Read again. After each exam answer, close your eyes and say it in your own words.
3. Take the quiz, then the viva questions, until none is marked “Not yet”.

### A full answer has five parts

1. **What** it is, in one plain sentence.
2. **Where** it sits in your pipeline.
3. **Why** you chose it.
4. **A number or a name** that proves it is yours.
5. **One limit** you know about.

This works for a spoken exam and for a written one. In a written exam, give each part its own sentence.

## The owner has seven questions

Picture the LahoreEats office. Fifty-nine restaurants in eight areas, riders going in and out, and the owner walks up to your desk. She asks seven things. Which area earns the most? Which cuisine is slowest to arrive? Which restaurants cancel too much? Did the payment company pay for everything? Which dishes earn the most? Does a bigger menu bring more orders? At what hour do we need the most riders?

Your first idea is to open the app’s own database and count. You try it at dinner time, and the app freezes. One machine is now doing two jobs: taking orders and answering you.

### Two kinds of work

Taking orders is many tiny jobs. Save one order. Change one status. Each job touches a row or two and must finish in a blink. This is **OLTP**, online transaction processing.

The owner’s questions are few and huge. Each reads thousands of orders and changes nothing. This is **OLAP**, online analytical processing.

So we separate them. We copy data out of the apps, clean it, and store it in a shape that makes questions cheap. The road that carries and cleans the data is a **data pipeline**. The person who builds the road is a **data engineer**. In this project, that is you.

Exam answer: what does your project do?

My pipeline collects three days of data from three systems of a food delivery company: live order events, restaurant and menu lists, and daily payment files. It cleans the data, stores it in layers on S3, and answers seven business questions on a dashboard. A new payment file starts it by itself.

### Three sources, two speeds

| Source | What it sends | Speed |
| --- | --- | --- |
| Mobile app | One event each time an order is placed, accepted, picked up, delivered or cancelled | Stream |
| Restaurant system | The full list of restaurants and dishes, on 22 and 25 November | Batch |
| Payment company | One file per day with the card and wallet payments it made | Batch |

**Batch** means collect first and process together later, like washing all the dishes at night. **Stream** means handle each item soon after it appears, like a waiter who carries each plate when it is ready.

An **event** is a fact with a time: “order 00681 was picked up at 21:53”. It never changes. A **snapshot** is a photo of a whole list on one day. Put two photos side by side and you see what changed. You cannot see what happened in between.

If they push: is this big data?

Honestly, the kit is about 6 MB. A laptop could handle it. The design is the one you would use for a thousand times more, and it shows all five Vs: volume (21,653 messages), velocity (a batch every 20 seconds), variety (JSON events and CSV files), veracity (duplicates, late messages, gaps) and value (seven answers).

### The data is dirty on purpose

Real data is like this. The manual asks you to find each problem, handle it and count it. Counting matters, because a problem you fix in silence is one the owner never hears about. These are the counts from your own dq and q4 tables:

- **440**  
  messages arrived twice
- **643**  
  messages arrived late
- **106**  
  orders came from 3 restaurants that were not in the first list
- **1**  
  restaurant moved to another area
- **3**  
  restaurants have no cuisine written down
- **5**  
  restaurants changed their rating
- **1**  
  payment file has a new column
- **45 + 27**  
  payments are missing, or have the wrong amount

## The cloud is a rented kitchen

To cook for a thousand guests you can buy land, build a kitchen, hire guards and repair the gas line yourself. Or you can rent a kitchen by the hour. **Cloud computing** is the second way, for computers. You rent servers, storage and software over the internet, use them as long as you need, and pay for what you used. Building your own is called **on-premises**.

The next question is how much of the kitchen you rent:

- **IaaS**  
  An empty room with gas and water. You install and repair everything inside. Example: EC2, which your project did not allow.
- **PaaS, managed service**  
  A working kitchen. You bring only the recipe. Examples: Glue, Athena, Kinesis.
- **FaaS**  
  A cook who appears when an order comes, makes one dish and leaves. Example: Lambda.
- **SaaS**  
  A restaurant. You sit down and eat. Example: Gmail.

**Serverless** means you never see the server. AWS starts it, repairs it and switches it off. S3, Firehose, Lambda, Glue, Athena, Step Functions and EventBridge all work this way in your project.

### Who does what in your kitchen

| Service | In the kitchen | In your pipeline |
| --- | --- | --- |
| Kinesis Data Streams | A moving belt that carries order slips | `pb-bsse24004-events`, one shard |
| Data Firehose | A clerk who packs slips into a crate every minute | `pb-bsse24004-firehose` |
| S3 | The store room | `pb-bsse24004-<account ID>` |
| Glue Data Catalog | The register that says what is on which shelf | Four databases: `_raw`, `_warehouse`, `_mart`, `_serving` |
| Lambda | Helpers who come only when called | `enrich`, `quality-checks`, `run-sql-stage`, `push-dashboard-metrics` |
| Glue job (Spark) | The crew for the heavy cooking | `pb-bsse24004-build-warehouse` |
| Athena | A clerk who reads the shelves and answers in SQL | Builds the mart and the answers |
| Step Functions | The head chef with the checklist | `pb-bsse24004-pipeline` |
| EventBridge | The bell at the delivery gate | `pb-bsse24004-new-settlement-file` |
| CloudWatch | The scoreboard on the wall | `pb-bsse24004-dashboard` |
| IAM | Staff badges that open doors | `LabRole` |

Exam answer: what costs money while nothing runs?

The Kinesis stream. A provisioned shard is billed for every hour it exists, about 0.36 US dollars per day. Lambda, Glue, Athena and Step Functions are billed only while they work. Storage in S3 is billed too, but a few megabytes cost almost nothing. So I create the stream last and delete it first.

If they push: is one LabRole for everything good practice?

No. The rule is **least privilege**: each badge opens only the doors its owner needs. The Learner Lab does not let us create roles, so every service wears LabRole. In a company, each function would have its own small role.

### Words you must be able to explain

Region

A place in the world where AWS has data centres. Yours is us-east-1, Northern Virginia.

Availability Zone

One or more separate data centres inside a Region. If one loses power, the others carry on.

Scalability and elasticity

Scalable: the system can grow to handle more work. Elastic: it grows and shrinks by itself as the load changes.

Availability and durability

Available: the service answers when you call. Durable: your data is still there next year.

IAM user, role, policy

A user is a person. A role is a badge that a service puts on. A policy is the list of doors the badge opens.

ARN and tag

An ARN is the full, unique name of a thing in AWS. A tag is a sticky note on it. Yours are project, owner and stage.

Shared responsibility

AWS protects the building. You protect what you do inside it: your data, your permissions and your code.

Console, CLI, SDK

Three ways to give AWS orders: with the mouse, with typed commands, or from code. boto3 is the SDK for Python. CloudShell is a terminal in the browser that is already signed in.

## The whole pipeline on one page

Here is the kitchen from above. Read the left side first, where data comes in. Then go down the middle, where it rests. Then the right side, where people work on it. Solid arrows carry data. Dashed arrows give orders. The small word in capitals on each box is its stage.

Every service and folder you built, with its real name. The numbers 1 to 5 are the order in which Step Functions starts the steps.

### Five stages, five sentences

1. **Ingest.** Kinesis receives the events, Firehose saves them unchanged, and the CSV files are uploaded as they are.
2. **Store.** One S3 bucket holds four layers, raw, warehouse, marts and serving, and one extra folder, stream/enriched.
3. **Transform.** Lambda labels events as they arrive. Glue cleans everything into nine tables. Athena shapes the mart and the answers.
4. **Serve.** The answer tables and the CloudWatch dashboard.
5. **Orchestrate.** EventBridge notices a new payment file. Step Functions runs the steps in order, and stops if a check fails.

### Your design has a name

Two paths run side by side. The stream path is quick and roughly right. The batch path is slower and exact. This pattern is called the **Lambda architecture**: a speed layer, a batch layer and a serving layer. The name has nothing to do with the AWS Lambda service. You just happen to use both. Its rival, the **Kappa architecture**, keeps only the stream path and replays the stream when something must be calculated again.

You also load the raw data first and clean it afterwards. That order is **ELT**: extract, load, transform. The older order, **ETL**, cleans before it stores. If you load first, you can always go back to the raw copy and start again.

The 30-second version

LahoreEats sends me order events, restaurant lists and payment files. Everything lands unchanged in a raw layer on S3. One path is live: a Lambda function labels each event and feeds a line chart. The other path is exact: a new payment file starts a Step Functions workflow. Glue rebuilds a clean warehouse in third normal form, a quality gate checks it, Athena builds a star schema and the answers, and a last Lambda function sends them to a CloudWatch dashboard.

### Draw it in two minutes

If the examiner gives you a blank page, draw in this order and say the sentence while you draw. Do it here first. Then do it on paper without looking.

Start with the store room in the middle: one S3 bucket. Write its four layers from top to bottom: raw, warehouse, marts, serving. Put the extra folder stream/enriched under raw.

## Ingest: the belt, the crate and the delivery gate

Dinner rush. Phones all over Lahore are sending messages: placed, accepted, picked up, delivered. Suppose every phone wrote straight into your final tables. One slow table would make every phone wait, and one broken table would lose messages. So we put a moving belt in between.

### Kinesis is the belt

A **producer** puts messages on the belt. Yours is producer.py. It sends 60 batches, one every 20 seconds. A **consumer** takes messages from the belt. The producer does not know who reads, and a slow reader does not slow the producer. This is called **decoupling**.

A message on the belt is a **record**. It has the data, a partition key and a sequence number. Reading a record does not remove it. The belt keeps it for 24 hours, so many consumers can read the same record, and one that fell asleep can go back and read again. A queue such as SQS works differently: once a worker has finished a message, it is gone.

Exam answer: why Kinesis, and not files or a database?

Orders happen all the time and the live chart must follow them within a minute, so I need a stream. Kinesis separates the app from my processing, keeps every event for 24 hours, and lets two consumers read the same events. If one consumer fails, it continues where it stopped and nothing is lost.

### One shard is enough, and you can prove it

A belt has a limited width. Each lane is a **shard**. One shard takes in up to 1,000 records per second and up to 1 MB per second, whichever limit comes first. It gives out up to 2 MB per second.

Records: all messages, divided by 60 batches of 20 seconds

21,653 records 1,200 s ≈ 18 records per second

Size: all bytes, divided by the same time

6.1 MB 1,200 s ≈ 0.005 MB per second

Shards: take the bigger need and round up

⌈max(18 1,000, 0.005 1)⌉ = ⌈0.018⌉ = 1

Your busiest batch has 745 records, still less than one shard can take in one second. If a shard is full, Kinesis refuses some records. The producer reads the reply, keeps the refused ones, waits a moment and sends only those again.

In **provisioned** mode you choose the number of shards. In **on-demand** mode AWS adjusts it for you, which costs more for a small, steady load. The manual asked for provisioned, so the number of shards was your decision.

If they push: what if LahoreEats grows 100 times?

Then I get about 1,804 records per second. One shard takes 1,000, so I need two, and a few more for the dinner peak. I would add shards or switch to on-demand. My code does not change.

### The partition key keeps an order together

How does Kinesis choose a lane? It takes the record’s **partition key**, runs it through a hash function, and the result points to one shard. The same key always lands in the same shard. The producer uses `order_id` as the key, so all messages of one order travel in one lane, and inside a lane records stay in the order in which they arrived.

With one shard, everything shares one lane anyway. The key starts to matter when you add shards. Try it below with your own 21,653 messages: choose the key and the number of shards, and see how full each lane gets. A lane that gets too much while others stay empty is a **hot shard**.

Key:

Shards:

Shard 1 25%

Shard 2 26%

Shard 3 25%

Shard 4 25%

5,543 different keys spread evenly. The fullest lane gets 26%, and a perfect split would be 25%.

Exam answer: why order_id as the partition key?

For two reasons. All events of one order go to the same shard, so they keep their order. And there are 5,543 different order IDs, so the load spreads evenly when I add shards. With area as the key there are only eight values, and the busy areas would overload their shard.

### Two consumers, two jobs

Firehose copies. Lambda labels. Both read every record at their own speed, and a mistake in your Lambda code cannot hurt the raw copy.

### Firehose is the crate

S3 does not like millions of tiny files. Firehose collects records in a **buffer** and writes one file when the crate is full (5 MB) or when 60 seconds have passed, whichever comes first. Your data is small, so the clock always won: 20 minutes of sending gave 20 files.

You gave it the prefix `raw/stream/`. Firehose adds folders for year, month, day and hour, in UTC. The setting for a new line after each record is off, because producer.py already ends every record with one.

|  | Kinesis Data Streams | Data Firehose |
| --- | --- | --- |
| **Job** | Keeps records so that others can read them | Delivers records to a place such as S3 |
| **Delay** | Under a second or so | About a minute with your setting |
| **Read again?** | Yes, for 24 hours | No, it only passes data on |
| **Capacity** | You choose the shards | Grows by itself |
| **Code** | You write the consumers | None, only settings |

If they push: your evidence file says “consumers: 0”. Why?

That field counts only **enhanced fan-out** consumers. They pay for their own 2 MB per second. Firehose and Lambda are ordinary consumers that share the shard’s 2 MB per second, so they are not counted. My data needs only a tiny part of that.

### Why does the same message arrive twice?

You send a message and hear no reply. Was the message lost, or only the reply? You cannot know. If you send it again, it may arrive twice. If you do not, it may be lost. So systems make one of three promises:

- **At most once:** it may be lost, but never comes twice.
- **At least once:** it is never lost, but may come twice.
- **Exactly once:** what everybody wants, and the hardest to build.

Kinesis, Firehose and Lambda work with **at least once**. So duplicates are normal, and removing them is your job. You found 440, which is 2% of all messages.

### The delivery gate for CSV files

The other two sources need no belt. Their files come complete, once or a few times. You upload them unchanged to `raw/batch/restaurants/`, `raw/batch/menu_items/` and `raw/batch/settlements/`. The settlements folder has a bell on it. We will hear it ring later.

## Store: one room, four shelves

### S3 keeps whole boxes

S3 is **object storage**. A **bucket** is the room. An **object** is a box: a file with a label. The label is the **key**, for example `raw/batch/settlements/settlements_2026-11-23.csv`. The slashes look like folders, but S3 has no real folders. The key is one long name, and the beginning of the name is called the **prefix**.

You cannot open a box and change one line in it. You replace the whole box. Remember this. It is the reason your pipeline writes complete files again instead of updating rows.

S3 is cheap, and a bucket can grow without limit. S3 keeps copies in several Availability Zones and is designed for a durability of 99.999999999%. People call that eleven nines.

### Four shelves

A kitchen does not keep muddy potatoes next to plated food. Your bucket has four layers, each cleaner than the one before.

| Layer | What is inside | Who writes it | Format |
| --- | --- | --- | --- |
| `raw/` | Everything exactly as it came | Firehose, and you | JSON, CSV |
| `warehouse/` | Nine clean tables in third normal form | Glue | Parquet |
| `marts/` | The star schema, four tables | Athena | Parquet |
| `serving/` | The answers q1 to q7, and dq | Athena | Parquet |

A fifth folder, `stream/enriched/`, is the live path’s own shelf.

Two rules hold this together. First, nobody ever edits raw. If you find a mistake in your cleaning code next month, you fix the code and build everything again from raw. Second, each layer is made from the one before it. The mart never looks at raw. When a number is wrong, you walk back one shelf at a time until you find where it went wrong.

Exam answer: why four layers?

Raw keeps the truth, so I can always rebuild. The warehouse holds each fact once, clean and checked. The mart has the shape that makes questions easy. Serving holds only the final answers. When something is wrong, I can check layer by layer.

Same idea, other names

Books call these layers **bronze, silver and gold**, or the medallion architecture. A store of raw files is a **data lake**. Clean tables for questions are a **data warehouse**. A **lakehouse** puts such tables on top of the files in a lake. In your project, “warehouse” is only the name of a layer. You did not use Amazon Redshift.

Each shelf is smaller and more useful

raw 6.4 MB

warehouse 1.6 MB

marts 0.24 MB

serving 12 KB

Size of each layer in your bucket, from your evidence file. The same three days shrink from 6.4 MB of raw files to 12 KB of answers.

### The register on the wall: Glue Data Catalog

S3 knows nothing about columns. The **Glue Data Catalog** is a register that says: the table orders lies at `warehouse/orders/`, it is Parquet, and these are its columns. A Glue **database** is a chapter of this register. It holds no data at all.

When you ask a question, Athena opens the register, finds the files and reads them. The columns are applied at that moment. This is **schema on read**. A classic database checks every row before it stores it. That is **schema on write**.

So when you drop a table, you tear a page out of the register. The files stay on the shelf. This surprised you on the night of the build, as you will see.

Exam answer: what is the Glue Data Catalog?

It stores metadata: table names, columns, formats and S3 locations. The data stays in S3. Athena reads the catalog to know how to read the files. I have four databases, one per layer.

### Parquet turns the table on its side

A CSV file stores row after row. To add up one column, the computer must read every row in full. **Parquet** stores column after column. Take four of your orders, each with a number, an area and its food revenue:

#### CSV: one order after the other

00681 DHA 3280 00157 DHA 1790 01714 DHA 5260 01810 Garden Town 3410

For the total revenue you must go through all four lines, twelve values.

#### Parquet: one column after the other

00681 00157 01714 01810 DHA DHA DHA Garden Town 3280 1790 5260 3410

Now you read one line, the four pink values.

Similar values lie next to each other, so they compress well. The file also knows the type of each column, and the smallest and largest value in each block, so whole blocks can be skipped. Athena charges by the amount of data it reads. Reading less is faster and cheaper.

If they push: then why keep CSV at all?

CSV is good for people and for exchanging small files. Any program can open it. Raw must stay exactly as it came, so raw stays CSV and JSON.

### Partitions are labelled drawers

You split the orders table by date. On S3 it looks like this:

```
warehouse/orders/order_date=2026-11-23/
warehouse/orders/order_date=2026-11-24/
warehouse/orders/order_date=2026-11-25/
```

A question about one day opens one drawer and leaves the others shut. That is **partition pruning**. Choose a column that questions filter by and that has few different values. The date is good. `order_id` would be terrible: 5,543 drawers with one slip in each. The table `fact_orders` in the mart is split the same way.

Many tiny files are slow to read, because opening each one takes time. This is the **small files problem**, and you have a little of it: `stream/enriched/` holds 457 files of about 16 KB each. A longer collecting time would give fewer, bigger files.

Exam answer: why partition by order_date?

Questions about orders are often about days, and there are few different days. A query for one day reads only that day’s folder. With three days of data the gain is too small to feel. I did it because the table grows by one folder per day, and the project asks for one large partitioned table.

## The live path: a helper with labels

Back to the belt. A message says that restaurant R150 has an order. The owner does not think in R150. She thinks in DHA and Chinese. Someone must add that now, while the food is still hot. That helper is a Lambda function called `pb-bsse24004-enrich`.

### Lambda in one minute

**Lambda** runs a small piece of your code when something happens, and then forgets it. You choose no server. You write a function called the **handler**, choose what wakes it, the **trigger**, and pay for the time it runs. One run may last at most 15 minutes. The first run after a quiet time is slower, because AWS must prepare the room first. That is a **cold start**.

### How the belt wakes the function

Between Kinesis and your function sits an **event source mapping**. It looks at the shard about once a second, collects records and calls your function with a small batch. Your settings say: up to 50 records, or whatever came in 10 seconds. It works on one batch at a time per shard, so the order is kept.

The starting position is **TRIM_HORIZON**, which means: begin with the oldest record still on the belt. The other choice, LATEST, would skip everything sent before the trigger existed.

Exam answer: what does your enrich function do?

It is the second consumer of my Kinesis stream. For every event it looks up the restaurant in the newest restaurant list and adds the area and the cuisine. It saves the result in stream/enriched/, and for each placed order it sends a CloudWatch metric with the area as a dimension. The dashboard draws that as a live line chart.

Check it with arithmetic

Cut each of your 60 batches into groups of 50 and you expect 458 groups. The evidence file counts 457 files in stream/enriched/. The settings explain the number.

### What the function does, step by step

1. It takes the newest restaurant list from `raw/batch/restaurants/` and remembers it for 60 seconds, so it does not read the file again for every batch.
2. It unpacks each record. Kinesis hands the data over in **base64**, a way to write any bytes with plain letters.
3. It looks up the restaurant and adds area and cuisine. An empty cuisine or an unknown restaurant becomes “Unknown”.
4. It saves the whole batch as one file in `stream/enriched/`.
5. For each `order_placed` message with a known area, it sends the number 1 to the metric `OrdersPlaced`, labelled with that area. The dashboard adds up the ones for each minute.

### Quick and roughly right

The live chart is not the exact truth, and you should say so before the examiner does. The function does not remove duplicates, and it cannot place a new restaurant that is not in the list yet. With the 22 November list, the live path counts 5,539 placed messages: 102 of them are doubles, and all 106 orders of the new restaurants are missing. The true number of orders is 5,543. The two mistakes nearly cancel each other, which is luck. The batch path gives the exact number.

Exam answer: why Lambda here, and Glue for the batch?

Each event needs one tiny job at once, so a function that wakes up for a few records fits. The batch must compare and join all records of three days, which needs memory and many hands working together. Spark is made for that.

### When the function fails

If your code throws an error, Lambda sends the same batch again, and again, until it works or the records are too old for the stream. Meanwhile the shard waits. One broken record can block the whole lane. There are settings against this: limit the number of retries, split a failing batch in two to find the bad record, and send what still fails to a separate place for later. You kept the defaults.

If they push: could Lambda process a record twice?

Yes. The connection from Kinesis to Lambda works at least once. A retry would write a second file and count again. For a live chart I accept this. The answers do not use stream/enriched/ at all, so they are not affected.

## The batch path: the big cooking

The payment company’s file has arrived and the bell has rung. Now the crew walks in. They take every box from the raw shelf and cook the whole menu from the beginning.

### Why Spark, and what is Glue?

Suppose you must sort a million order slips. Alone, you need days. With ten people you need a plan: split the slips into piles, let each person work on a pile, then swap slips so that all slips of one order meet on one table. **Spark** is that plan for computers. The **driver** holds the plan. The **executors** do the work. A pile is a **partition**. Swapping slips is a **shuffle**, and it is the slow part, because data travels between workers.

**AWS Glue** gives you Spark without owning machines. Your job used Glue 4.0 with two G.1X workers, each with 4 virtual CPUs and 16 GB of memory. One runs the driver and the other does the work. Each run took about two minutes.

Spark is **lazy**. When you write a filter or a join, it only adds a line to the plan. The work starts when you ask for a result, such as a count or a saved file. That way Spark can improve the whole plan before it begins. The older Hadoop MapReduce wrote to disk after every step. Spark keeps data in memory between steps, which is usually much faster.

Exam answer: why Glue for the warehouse and Athena for the mart?

Building the warehouse is real programming: nested JSON, removing duplicates, files with different columns, counting problems. Spark is good at that. After that the data is clean, and the mart and the answers are plain SQL. For SQL, Athena is simpler: no cluster, and I pay per query.

### Eight problems, and what your code does about each

| Problem | How the code finds it | What it does | Count |
| --- | --- | --- | --- |
| **Message came twice** | Two messages have the same event_id | Keeps the first one to arrive, by batch_seq | 440 |
| **Message came late** | Its event_time is earlier than the latest event_time in the batch before | Keeps it and counts it. All sums use event_time, so nothing goes wrong | 643 |
| **Restaurant not in the list** | It is in the 25 November list and not in the 22 November list | Keeps the orders. They find their restaurant when the new list arrives | 3 (106 orders) |
| **Restaurant moved** | Same restaurant_id, different area | Keeps both areas with their dates | 1 |
| **No cuisine** | The cell is empty | Shows it as Unknown, so its orders stay in the sums | 3 |
| **Rating changed** | The two lists have different ratings | Keeps the newest | 5 |
| **File got a new column** | wallet_provider is in the header | Reads each file with its own header and joins by column name | 1 file |
| **Payment missing or wrong** | Compares each paid order with the payment files | Measures both in the table q4 | 45 and 27 |

### Removing duplicates with a window

Order 00681 has a double: its “accepted” message came in batch 16 and again in batch 18, with the same event_id. Spark brings equal event_ids to the same pile, numbers them by arrival and keeps number one.

Pile 1

accepted f565, batch 16  
placed 9dff, batch 16

Pile 2

delivered bec9, batch 17

Pile 3

accepted f565, batch 18

Shuffle: equal event_ids meet

Pile 1

accepted f565, number 1  
accepted f565, number 2

Pile 2

placed 9dff, number 1

Pile 3

delivered bec9, number 1

```
w = Window.partitionBy("event_id").orderBy("batch_seq")
events = raw.withColumn("rn", row_number().over(w)).filter("rn = 1")
```

What if you forgot this step? 105 orders would be counted twice, and PKR 277,590 of revenue would be invented.

Exam answer: how do you remove duplicates?

Every event has a unique event_id. I use a window function: group by event_id, order by batch_seq, give each row a number and keep number one. So the first arrival wins. That takes 21,653 messages down to 21,213, which means 440 duplicates.

### Late does not mean wrong

Every event has two times. **Event time** is when it happened in Lahore. **Processing time** is when it reached you. Look at order 00157. The food was delivered at 19:54 on 23 November. The message that it had been *placed*, at 19:19, reached you eight batches later, in the middle of the next day’s messages.

In 3,004 of your 5,543 orders, some other message arrived before “placed”. If you grouped by arrival, orders would fall into the wrong hour or the wrong day. You group by event_time, so it does not matter when a message came in.

A system with only a stream must decide how long to wait for late messages before it closes an hour. That waiting line is called a **watermark**. Your batch path does not need one, because it reads everything again each time.

Exam answer: what is a late event?

An event whose event_time is earlier than the latest event_time in the batch before it. I found 643 and count each one once, at its first arrival. They do not change my answers, because I calculate with event time and not with arrival time.

### The new column that moved everyone one seat

On 25 November the payment company adds a column without telling anyone. It puts the column in the middle, before the amount. Switch between the two ways of reading the file:

| settlement_id | order_id | restaurant_id | payment_method | amount_pkr | settled_at |
| --- | --- | --- | --- | --- | --- |
| STB4A05A6A | …05454 | R123 | wallet | NayaPay | 2189 |

The columns of the older files are used as a pattern. “NayaPay” lands in amount_pkr, is not a number, and becomes empty. The real amount sits under settled_at. All 831 amounts of that day are lost, there is no error message, and Q4 reports 21 wrong payments where there are 27.

Your code reads each file with its own header and joins them with `unionByName(allowMissingColumns=True)`. Columns meet by name, and the older files get an empty wallet_provider. When the shape of incoming data changes over time, we speak of **schema evolution**.

Notice how quiet the mistake is. Nothing turns red. The number of rows is right. Only the money is gone. That is why the manual says: read every file by its header.

Exam answer: what happened to the file on 25 November?

It has a new column, wallet_provider, before amount_pkr. If I read it by position, the amounts are lost without any error message. So I read every settlement file with its own header and combine them by column name. The dq table counts one file with a new column.

### Five hours in the wrong direction

13:00 in Lahore is 08:00 in UTC. Spark and Athena store timestamps in UTC. Ask such a timestamp for its hour and you may get 8 where you expect 13, and the owner sends out her riders at breakfast.

Your events carry Pakistan time as text: `2026-11-23T21:27:36+05:00`. So your code cuts the date and the hour directly out of the text. For durations it turns both times into real timestamps, because the difference between two moments is the same in every time zone.

### Cook everything again, every time

Each run throws away the old warehouse and builds it again from raw. This is a **full rebuild**. The other way is **incremental**: process only what is new and merge it in. A full rebuild is simple, and it repairs earlier mistakes by itself. Its price is that it reads everything each time. With 6 MB that takes two minutes. With 6 TB you would read only the new day and replace only that day’s partition.

Exam answer: full rebuild or incremental?

I rebuild everything on each run. With 5,543 orders it takes two minutes, it is easy to reason about, and running it again gives the same result. The cost is that I read old data again. For millions of orders per day I would process only the new partition.

## Normalization, one receipt at a time

This is the part the manual names directly: **your normalization steps**. Take a pen and do it with me. We use order 00681 and one more order from the same noodle house, because you need two receipts to see the trouble.

One word first: functional dependency

“X decides Y.” If you know the restaurant_id, you know the restaurant’s name. We write restaurant_id → name. Normalizing means: find out who decides what, and give each decider its own table.

### The receipt as it arrives

| order_id | customer | restaurant | name | area | items |
| --- | --- | --- | --- | --- | --- |
| 00681 | C04016 | R150 | Rehmat Noodle House | DHA | M0664 ×1, M0649 ×1, M0669 ×2 |
| 00157 | C06313 | R150 | Rehmat Noodle House | DHA | M0652 ×2, M0651 ×1 |

Three things go wrong with one big table like this:

- **Update problem.** The noodle house changes its name. You must correct it in all of its 115 orders. Miss one, and it has two names.
- **Insert problem.** A new restaurant has no orders yet, so there is no row where you could write it down.
- **Delete problem.** You delete the only order of a restaurant, and the restaurant disappears with it.

### First normal form: one value in each cell

The items cell holds a list. Break it open, one row per dish. In the Glue code this step is called `explode`. Now one column is not enough to name a row. The key is two columns together: order_id and item_id.

| order_id | item_id | qty | dish | price | customer | restaurant | name |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 00681 | M0664 | 1 | Hot & Sour Soup (Small) | 330 | C04016 | R150 | Rehmat Noodle House |
| 00681 | M0649 | 1 | Szechuan Beef + Soft Drink | 1570 | C04016 | R150 | Rehmat Noodle House |
| 00681 | M0669 | 2 | Hot & Sour Soup + Soft Drink | 690 | C04016 | R150 | Rehmat Noodle House |

### Second normal form: nothing may depend on half of the key

Look at the colours. The yellow cells, customer and restaurant, depend only on the order_id. The pink cells, dish and price, depend only on the item_id. Only qty needs both. So we split the table into three:

#### order_items

| order_id | item_id | qty |
| --- | --- | --- |
| 00681 | M0664 | 1 |
| 00681 | M0649 | 1 |
| 00681 | M0669 | 2 |

#### menu_items

| item_id | dish | price |
| --- | --- | --- |
| M0664 | Hot & Sour Soup (Small) | 330 |
| M0649 | Szechuan Beef + Soft Drink | 1570 |
| M0669 | Hot & Sour Soup + Soft Drink | 690 |

#### orders

| order_id | customer | restaurant | name |
| --- | --- | --- | --- |
| 00681 | C04016 | R150 | Rehmat Noodle House |
| 00157 | C06313 | R150 | Rehmat Noodle House |

### Third normal form: no middle man

In orders, the order_id decides the restaurant_id, and the restaurant_id decides the name. So the name depends on the key only through a middle man. This is a **transitive dependency**. Move name, cuisine and rating to a table called restaurants. Leave the restaurant_id behind in orders as a **foreign key**, a pointer to the row in the other table.

Now the name is written once. Here is the rule to remember: every column must tell you about the key, the whole key, and nothing but the key.

### The other tables

- **deliveries** and **cancellations.** Every order ends in one of two ways: 5,010 were delivered and 533 were cancelled. In one table, every row would have empty cells. So each ending has its own table.
- **order_events** is the full diary: all 21,213 different messages.
- **restaurant_areas** remembers where each restaurant was, and when.
- **settlements** comes from another company, so it stays separate.

Exam answer: explain your normalization steps

I start with the raw order event. It holds a list of dishes, so it is not in first normal form. For 1NF I put each dish in its own row, with the key order_id and item_id. For 2NF I remove columns that depend on half of the key: customer and payment go to orders, dish name and price go to menu_items, and only quantity stays in order_items. For 3NF I remove columns that depend on another non-key column: the restaurant’s name and cuisine depend on restaurant_id, so they go to restaurants. Deliveries, cancellations, events, areas and settlements get their own tables. That makes nine.

Your nine warehouse tables. The bold columns are the primary key. One order has many events and dishes, and at most one delivery, one cancellation and one settlement.

### Where you bend the rules

Your warehouse is not perfectly strict in three places. Know them before the examiner finds them.

- `orders.order_date` can be calculated from placed_at. You keep it because the table is partitioned by it.
- `restaurants.area` repeats the current area, which is also the open row in restaurant_areas. It is handy, but a strict design would drop it.
- `settlements` repeats restaurant_id and payment_method, which orders already knows. You keep the row as the payment company sent it, so that you can compare both sides.

If they push: is settlements really in 3NF?

In my data, yes. Each order has at most one settlement, so order_id is also a key of that table. A column that depends on a key does not break 3NF. If one order could have two settlements, the rule would be broken.

## The noodle house that moved

On 24 November, Rehmat Noodle House left DHA and opened in Garden Town. Order 00681 was placed on the 23rd. When the owner asks for the revenue of DHA on the 23rd, does this order count? Of course. The soup was cooked in DHA.

But the newest restaurant list says Garden Town. If you keep only the newest list, you rewrite history.

### Two ways to remember

The details of a restaurant change slowly, now and then. A table that describes such things is a **slowly changing dimension**, SCD for short.

**Type 1** overwrites. The old value is gone. That is fine when nobody asks about the past. You use it for the rating, which changed for five restaurants. No question needs the old rating.

**Type 2** adds a new row, and every row gets dates. Nothing is lost. You use it for the area, because Q1 and Q7 need the area on the order date. (There is also Type 3, an extra column for the previous value. It remembers only one step back.)

| restaurant_id | area | valid_from | valid_to |
| --- | --- | --- | --- |
| R150 | DHA | 2024-04-14 | 2026-11-24 |
| R150 | Garden Town | 2026-11-24 | empty: still true |

`valid_from` is the updated_on date in the restaurant list, as the manual asks. `valid_to` is the valid_from of the next row. The code finds it with `lead()`, a function that looks one row ahead.

Exam answer: what are SCD Type 1 and Type 2?

Type 1 overwrites the old value. Type 2 adds a new row with valid_from and valid_to, so history is kept. I use Type 2 for the area of a restaurant, because revenue per area must use the area on the order date. I use Type 1 for the rating, because no question asks for old ratings. One restaurant moved, so 59 restaurants have 60 rows.

23 Nov 24 Nov 25 Nov DHA *valid* *closed* *closed* Garden Town *not yet* *valid* *valid* order 00681\
21:27

For every day, exactly one row is valid.

### Asking for the version that was true then

```
JOIN dim_restaurant dr
  ON dr.restaurant_id = fo.restaurant_id
 AND fo.order_date >= dr.valid_from
 AND (dr.valid_to IS NULL OR fo.order_date < dr.valid_to)
```

Read it as: give me the row that was valid on the order date. This is an **as-of join**. The first day belongs to the period and the last day does not. If both ends belonged to it, 24 November would match two rows, and every noodle order of that day would count twice.

If they push: which area does your live Lambda use?

The one in the newest list, without history. Events are labelled soon after they happen, so the newest list is normally right. For exact numbers I use the batch path.

### What if you had used Type 1 for the area?

Q1, food revenue on 23 November in PKR

DHA 504,510

Garden Town 342,840

All 36 noodle orders of that day stay in DHA, where they were cooked.

One limit remains. You have only two photos, from 22 and 25 November. If a restaurant had moved twice in between, you would know only the last move.

## The star schema is the plate for the guest

The pantry is perfect for the cook: every thing in one jar. The guest does not want to walk past nine jars. She wants a plate. The star schema is the plate.

### Facts and dimensions

A **fact** table records things that happened, with numbers you can add up. A **dimension** table describes who, what and where, with words you group by. Take the question “food revenue by area”. The revenue comes from a fact table. The area comes from a dimension table.

### Say the grain first

The **grain** is what one row stands for. Decide it first, and say it first in the exam: one row per order in `fact_orders`, and one row per dish in an order in `fact_order_items`.

Exam answer: you have 3NF. Why build a star as well?

They serve different people. In 3NF each fact is stored once, so the data stays correct while I clean and check it. But a question needs many joins. The star puts the numbers in fact tables and the descriptions around them, so most questions need one join or none. The mart repeats some data, which is safe, because I never edit it. I rebuild it from the warehouse.

Your mart. Two fact tables share the descriptions around them. Some books call that a fact constellation. The manual asks for this shape under the name star schema.

|  | Warehouse, 3NF | Mart, star schema |
| --- | --- | --- |
| **Made for** | Storing correctly | Asking easily |
| **Tables** | Nine | Four |
| **Repeated data** | As little as possible | Some, on purpose |
| **Joins per question** | Many | Usually one or none |
| **Built by** | Glue, from raw | Athena, from the warehouse only |

### CTAS: save the answer as a table

**CREATE TABLE AS SELECT** runs a query and stores the result as a new table, here as Parquet files. Every mart table and every answer table is one such statement:

```
CREATE TABLE pb_bsse24004_mart.fact_order_items
WITH (format = 'PARQUET', external_location = 's3://.../marts/fact_order_items/') AS
SELECT oi.order_id, oi.item_id, oi.qty,
       mi.price_pkr          AS unit_price_pkr,
       oi.qty * mi.price_pkr AS line_revenue_pkr
FROM   pb_bsse24004_warehouse.order_items oi
JOIN   pb_bsse24004_warehouse.menu_items  mi ON mi.item_id = oi.item_id
```

A **view** is different. A view stores only the question and runs it again each time. CTAS stores the result.

If they push: where is your date dimension?

I have none. The date is a column in fact_orders, and the table is partitioned by it. With three days of data, a date table with weekdays and holidays would add nothing. For a year of data I would add one.

### Two traps you avoided

**Counting money twice.** Order 00681 has three dishes, so it has three rows in fact_order_items. Join them to the order and add up the order total, and 3,280 becomes 9,840. This is called **fan-out**. Your code first adds up the dishes of each order, and only then joins one number per order.

**Losing orders in a join.** `fact_orders` starts from orders and uses `LEFT JOIN`. An order without a delivery or a payment stays in the table, with empty cells. An inner join would drop it, and the missing payments you look for in Q4 would vanish.

Exam answer: what is the grain of your facts?

fact_orders has one row per order, 5,543 rows. fact_order_items has one row per dish in an order, 14,038 rows. dim_restaurant has one row per version of a restaurant, and dim_menu_item one row per dish.

## The seven answers

All numbers come from your own answer tables. Learn the trick behind each answer. The number alone will not save you.

### Q1. Which area earns the most?

Bahria Town: PKR 3.10 million of 13.99 million, which is 22%.

Food revenue over three days, in thousands of PKR

Bahria Town 3,099

Model Town 2,091

Cantt 1,924

Johar Town 1,840

Garden Town 1,518

Gulberg 1,435

DHA 1,400

Iqbal Town 681

**The trick:** only delivered orders, only the food without the delivery fee, and the area that was valid on the order date. The table q1 has 24 rows: eight areas on three days.

### Q2. Which cuisine is slowest?

41.1 minutes

That is Desi, the slowest of the known cuisines. Chinese is the quickest with 37.8. The three restaurants without a cuisine are slower still, with 43.1, and appear as Unknown.

**The trick:** count the minutes from placed to delivered for each order, then take the average per cuisine. Your noodle order took 39.8 minutes.

### Q3. Who cancels too much?

21.43%

Lahori Sajji Point cancelled 15 of 70 orders. Over all restaurants it is 9.6%.

**The trick:** only restaurants with at least 30 orders count. Anarkali Pulao House cancelled 4 of 23, which is 17.39%. Without the rule it would stand in third place. With so few orders, one cancellation more or less changes the rate by four points.

### Q4. Did the payment company pay?

45 not paid, 27 wrong

2,774 card and wallet orders were delivered. For 45 of them, worth PKR 141,195, no payment came. Another 27 were paid with the wrong amount, and LahoreEats is short by PKR 2,050 on those.

**The trick:** start from the orders and `LEFT JOIN` the payments. Where the right side is empty, the payment is missing. This is called an **anti-join**. The 2,050 is a net figure: 19 orders were underpaid by 3,150 and 8 were overpaid by 1,100. Cash orders never appear in the payment files, so you leave them out.

### Q5. Which dish earns the most?

PKR 223,260

“Family Deal: Chicken Karahi (half)” from Butt Dhaba.

**The trick:** quantity times price for each line, only for delivered orders, summed per item_id. Group by the ID and not by the name: two restaurants sell a “Family Deal: Cheese Lover Pizza (L)”, and both are in the top ten.

### Q6. Do bigger menus bring more orders?

A little. Each dot below is one of your 59 restaurants. The further right, the more dishes on the menu. The higher, the more orders per day.

Move over a dot, or tap it, to see the restaurant.

Exam answer: what does 0.44 mean?

It is the Pearson correlation between menu size and orders per day. It goes from −1 to +1, and 0 means no straight-line relation. 0.44 is a moderate, positive relation: restaurants with bigger menus tend to get more orders. It does not prove that a bigger menu causes more orders. Maybe busy restaurants can afford to add dishes.

Now the calculation, step by step. Call the menu size *x* and the orders per day *y*.

1. Take the averages: 13.68 dishes and 31.88 orders per day.
2. For each restaurant, note how far it is from both averages, and multiply the two distances. If both are above average, or both below, the product is positive.
3. Add up all 59 products: 2,457.
4. Divide by the size of the spread, so that the result always lies between −1 and +1.

r = ∑(x − x¯)(y − y¯) ∑(x − x¯) 2 ⋅ ∑(y − y¯) 2 r = 2,457 2,185⋅14,241 = 2,457 5,578 = 0.44

Square it and you get 0.19. Menu size goes together with about a fifth of the differences between restaurants. The rest has other reasons. Royal BBQ breaks the pattern best: 14 dishes and 82 orders a day.

If they push: why divide by days open?

Urban Shawarma opened on 25 November and got 31 orders that day. Divided by three days it would look like a quiet place with 10 orders a day. So I divide by the days it was open: 3, 2 or 1.

### Q7. When are riders needed most?

Area DHA

10 11 12 13 14 15 16 17 18 19 20 21 22 23

DHA is busiest in hour 22, from 22:00 to 22:59, with 40.3 pickups per day.

**The trick:** take the hour from the text of picked_up_at, count the orders per area and hour, divide by three days, and keep the biggest per area. On a tie the earlier hour wins.

If they push: why does your table have hour 23?

The appendix speaks of hours 10 to 22. I use the hour of pickup, because that is when the rider is needed. 32 orders were placed after 22:00 and picked up after 23:00. If I used the hour of ordering, the peak in Bahria Town, DHA and Model Town would come one hour earlier.

## Control: the head chef and the bell

Many hands do the cooking. Somebody must call the steps in the right order, notice when one fails, and refuse to serve bad food.

### The bell: EventBridge

Your bucket has EventBridge switched on, so S3 reports every new object to it. A **rule** listens with a **pattern**. Yours says: the sender is S3, the event is “Object Created”, the bucket is mine, and the key begins with `raw/batch/settlements/`. When an event matches, the rule starts its **target**, your state machine. A new menu file does not ring the bell, because its key begins differently.

This is **event-driven**. The other way is a timer, for example every night at two. A timer runs even when no file has come, and it waits even when the file came early.

Exam answer: how does a run start, and how can it stop?

A new file in raw/batch/settlements/ makes S3 send an event. My EventBridge rule matches it and starts the Step Functions workflow. The run stops in two places: if the Glue job fails twice, or if a quality check fails. Then the Choice state goes to a Fail state, and the mart and the answers are not touched.

One complete run on the left, with the two places where it can stop. The stream path on the right works all the time.

### The checklist: Step Functions

A **state machine** is a checklist that a computer can follow. You write it in JSON, in a format called Amazon States Language. Every box is a **state**, and yours has eight:

- Five **Task** states that do work: RunGlueJob, QualityChecks, BuildMart, BuildAnswers and PushDashboardMetrics.
- One **Choice** state, QualityGate. It is an “if”.
- Two **Fail** states that end the run with an error: GlueJobFailed and QualityCheckFailed.

Other kinds that you did not need are Wait, Parallel, Map, Pass and Succeed.

Three details matter:

- **.sync.** The Glue step ends with `.sync`. It means: start the job and wait until it is finished. Without it, the checks would run at once, on the old tables.
- **Retry and Catch.** If Glue fails, the machine waits 30 seconds and tries once more. If it fails again, Catch leads to GlueJobFailed.
- **Standard workflow.** Every step runs exactly once unless you ask for a retry, and a run may last up to a year. The other type, Express, is for many short runs of at most five minutes.

If they push: why not one big script?

If a script breaks in the middle, I must find out where, and start everything again. The state machine shows me which step failed and why, it retries by itself, and each step uses the service that suits it.

### The taste test: quality checks and the gate

A Lambda function asks Athena eight questions about the new warehouse. Three of them test that a **primary key** has no doubles: orders, restaurants and settlements. Five test that a **foreign key** finds its parent: every dish, event, delivery and cancellation must have its order, and every area row must have its restaurant. Athena does not enforce keys the way a classic database does, so you must ask.

The function answers `passed: true` or `false`. The Choice state only reads that answer. True leads to BuildMart. Everything else takes the default road to QualityCheckFailed, so a strange answer also stops the run.

Imagine that someone uploads the 24 November payment file again under a new name. Now 1,021 settlement_ids exist twice. The key test finds them and the run stops. The owner still sees the last good answers. You delete the wrong file from raw and start the run again.

Exam answer: what do your checks test?

Eight things. Three primary keys must be unique: orders, restaurants and settlements. Five foreign keys must exist: items, events, deliveries and cancellations must belong to an order, and areas to a restaurant. Orders from restaurants that are not in the list yet are kept on purpose, so I do not stop the run for them.

### Press the button twice, get the same result

A step that you can repeat without changing the result is **idempotent**. Press a lift button five times and the lift still comes once. Your pipeline is built this way at every step. Glue overwrites the warehouse files. For each mart and answer table, the code drops the old table, deletes its old files in S3, and creates it again from the layer before.

### Why one file at a time?

By default a Glue job allows only one run at a time. If two payment files arrive together, the bell rings twice. The second run finds the job busy, tries again after 30 seconds, and fails, because your job needs two minutes. The file is not lost. It is in raw, and the next run reads everything. That is why the manual says: load one day, wait, then load the next.

Exam answer: what if two files arrive together?

Then EventBridge starts two runs. My Glue job allows one run at a time, so the second run fails after one retry. No data is lost, because the file is in raw and the next run reads all files. A better design would put the runs in a queue, or start one run for several files.

## Serve: the scoreboard on the wall

The owner will never open Athena. She looks at the wall.

### What CloudWatch understands

**CloudWatch** is the service that watches everything in AWS: metrics, logs, alarms and dashboards. A **metric** is a number over time. It has a **namespace** (yours is pb-bsse24004), a **name** such as Q2_AvgDeliveryMinutes, and **dimensions**, the labels that separate one value from another, such as cuisine = Desi.

CloudWatch charts can draw only metrics, and your answers are tables in S3. So the last Lambda function reads every answer table through Athena and sends each value with `put_metric_data`.

The time on each value is *now*, and not November. CloudWatch refuses points that are older than two weeks, and your orders were already a month old.

### The zero that was not zero

A number widget shows the latest moment. You send each value only once per run, so a little later the latest moment is empty and the widget shows 0. The setting `setPeriodToTimeRange` tells the widget to look at the whole time range on the screen.

Exam answer: why send answers to CloudWatch as metrics?

Because a CloudWatch chart can read only metrics, and my answers are Parquet tables. So the last step reads them with Athena and sends each value with put_metric_data. I use the current time, because CloudWatch refuses data older than two weeks. The area, cuisine or group becomes a dimension.

If they push: how do you make sure a chart shows the latest value?

Every run sends all values again. Most of my charts use Maximum or Average over one day, and equal values stay equal. Q1 and the Q7 bars use Sum. That is risky, because two runs on one day could be added together. In my screenshot the numbers match the answer tables, but I would change these two to Maximum.

### Where the marks went

Your dashboard has twelve widgets with data, and it lost 2.67 marks for their type. The manual says that tables are **Markdown text widgets**. Yours were metric tables, which show only a label with Min, Max and Sum. Such a table can say R104 and 21.4%. It cannot say “Lahori Sajji Point”, because a metric is a number and has no room for text. The data quality counts were a table too, and should have been numbers.

The design document lost 6 marks: only one block per stage, most S3 folders missing, and no flow diagram. The two diagrams on this page are the complete versions. Learn to draw them.

Exam answer: what would you change on your dashboard?

The tables for Q1, Q3, Q5 and the Q7 peaks should be Markdown text widgets, so that they can show names. The data quality counts should be number widgets. And the pie for Q1 should have eight slices, one per area. Mine has 24, because I sent one value per area and day.

## Your code, file by file

An examiner may name one of your files and ask what it does. For each file you need one good sentence.

| File | Runs in | What it does |
| --- | --- | --- |
| `producer.py` | Your own computer | Comes with the kit. Sends 60 batches to Kinesis, at most 500 records per call. It writes down which batches are sent, so you can stop it and go on later. |
| `enrich_lambda.py` | Lambda, enrich | Adds area and cuisine to each live event, saves the event, and counts placed orders per area. |
| `build_warehouse.py` | Glue | Reads all raw files, cleans them, counts the problems, writes the nine tables and enters them in the catalog. |
| `quality_checks.py` | Lambda, quality-checks | Asks Athena eight questions about keys and answers passed: true or false. |
| `run_sql_stage.py` | Lambda, run-sql-stage | Reads one of the two SQL files from S3 and lets Athena run it, one statement after the other. The workflow calls it twice, for the mart and for the answers. |
| `02_mart.sql` | Athena | Builds the four tables of the star schema from the warehouse. |
| `03_answers.sql` | Athena | Builds q1 to q7 from the mart, and the dq table. |
| `push_dashboard_metrics.py` | Lambda, push-dashboard-metrics | Reads every answer table and sends the values to CloudWatch as metrics. |
| `state_machine.asl.json` | Step Functions | The checklist with its eight states. |
| `provision.py` | CloudShell, once | Creates the services from code, with their names, tags and settings. If something already exists, it updates it. |
| `build_dashboard.py` | CloudShell, once | Writes the dashboard with its twelve widgets. |

### Ten lines they may point at

`"PartitionKey": ev["order_id"]`

All messages of one order go to the same shard.

`base64.b64decode(rec["kinesis"]["data"])`

Kinesis hands the data to Lambda as base64 text. This turns it back into JSON.

`.option("recursiveFileLookup", "true")`

Look inside all folders below raw/stream/. Without it, Spark finds no files here and does not complain.

`F.substring("event_time", 1, 10)`

Cut the date out of the text, so it stays the date in Pakistan.

`unionByName(df, allowMissingColumns=True)`

Put files together by column name. A column that is missing in one file becomes empty.

`F.lead("updated_on").over(w_area)`

The start date of the next version becomes the end date of this one.

`.write.mode("overwrite")`

Replace the old table. This makes the Glue job safe to repeat.

`MSCK REPAIR TABLE orders`

Tell the catalog which date folders now exist. Without it, Athena would find no rows in orders.

`COALESCE(NULLIF(TRIM(r.cuisine), ''), 'Unknown')`

Read it from the inside: cut spaces, turn an empty text into NULL, turn NULL into Unknown.

`glue:startJobRun.sync`

Start the Glue job and wait until it is finished.

A word for provision.py

Building services from a script instead of clicking is called **infrastructure as code**. If the account is wiped, the same script builds everything again, with the same names. CloudFormation and Terraform go one step further: you describe the result, and the tool works out the steps.

### Queries to write by hand

A written exam can ask for SQL. These are short versions of your own queries, and each one gives the same numbers on your data. Table names are shortened: in Athena, the database name stands in front.

```
SELECT r.area, o.order_date,
       COUNT(*)                AS delivered_orders,
       SUM(o.food_revenue_pkr) AS food_revenue_pkr
FROM   fact_orders o
JOIN   dim_restaurant r
  ON   r.restaurant_id = o.restaurant_id
 AND   o.order_date >= r.valid_from
 AND  (r.valid_to IS NULL OR o.order_date < r.valid_to)
WHERE  o.is_delivered
GROUP  BY r.area, o.order_date;
```

Q1: delivered orders and food revenue per area and day

- fact_orders has one row per order, so COUNT(\*) counts orders.
- The three lines after ON pick the version of the restaurant that was valid on the order date.
- WHERE removes cancelled orders before anything is added up.
- GROUP BY gives one row per area and day: 8 times 3 is 24 rows.

### Five ideas behind all of them

WHERE and HAVING

WHERE removes rows before they are grouped. HAVING removes groups after they are counted.

JOIN and LEFT JOIN

JOIN keeps only rows with a partner on both sides. LEFT JOIN keeps every row of the left table and fills the gaps with NULL.

GROUP BY and window functions

GROUP BY gives one row per group. A window function, written with OVER, keeps all rows and adds a value to each.

WITH

Gives a small result a name, so that the next step can use it. Also called a common table expression, CTE.

NULL

Means “not known”. A comparison with NULL is never true, not even NULL = NULL. Use IS NULL.

## The night it was built: seven failures, four successes

Your evidence file remembers the night of 24 December. The workflow ran eleven times, and the first seven runs failed. Learn this list well. Anyone can describe a pipeline that works. Someone who can explain why it did not work has understood it.

| Time | Started by | What happened | Why, and what fixed it |
| --- | --- | --- | --- |
| 23:42 | 23 November file | The Glue job failed | The evidence only says that Glue failed. The comments in your code name two causes: no stream file had reached raw yet, and the 25 November list was not there. Now the code first looks which files exist, and tells Spark the columns itself. |
| 23:53 | By hand | The Glue job failed | The same family of problems. |
| 00:01 | By hand | KeyError: ROLL | The SQL file is a template, and {roll} is replaced by your roll number. One comment contained {ROLL} in capitals, and Python looked for a value with that name. The comment was changed. |
| 00:07 | By hand | mismatched input ‘only’ | The code cut the file at every semicolon. One semicolon stood inside a comment, so Athena received half a sentence. Now the code skips comments and quoted text. |
| 00:14 | By hand | AMBIGUOUS_NAME: order_id | Two joined tables both have a column order_id, and the query did not say which one. Write the short table name in front, for example d.order_id. |
| 00:21 | By hand | HIVE_PATH_ALREADY_EXISTS | DROP TABLE removed the table from the catalog, but its files stayed in S3. CTAS refuses to write into a folder that is not empty. Now the code deletes the old files first. |
| 00:27 | By hand | ParseException at \_q6_base | A table name began with an underscore, which DROP TABLE accepts only in backticks. The table was renamed to q6_base. |
| 00:32 | By hand | Succeeded | The first complete run. |
| 00:39 | 24 November file | Succeeded | Started by EventBridge. |
| 00:44 | 25 November file | Succeeded | Started by EventBridge. Now all three days are in. |
| 00:55 | By hand | Succeeded | The same files once more. |

### The worst error had no message

One failure is not in the list, because nothing turned red. Every count came out as 0.

Firehose stores its files in folders for year, month, day and hour. Spark did not look inside those folders. It found no files and made an empty table. And since the code had already told Spark the columns, there was nothing to complain about. One setting fixed it, `recursiveFileLookup`.

For a computer, an empty result is not an error. Somebody has to ask whether the number of rows makes sense.

Exam answer: what was the hardest problem in your project?

A run that produced zero rows without any error. Firehose writes into date folders, and Spark did not look inside them. The code gave Spark the columns, so it simply made an empty table. The fix was one setting, recursiveFileLookup. It taught me that a pipeline must check row counts, and not only wait for error messages.

## Eleven choices you must be able to defend

The manual fixed the services. Inside each stage, the design was yours. “Why did you do it like this?” is the heart of a design defense. A strong answer gives the reason and then says when the other way would be better.

| Choice | Why | The other way, and when it is better |
| --- | --- | --- |
| **One Kinesis shard** | The load is 18 records per second, and one shard takes 1,000. One shard is also the cheapest. | More shards, or on-demand mode, when the load grows or jumps. |
| **Lambda batches of 50 records or 10 seconds** | The live chart counts per minute, so ten seconds are quick enough. Fifty records at once need far fewer calls than one by one. | Bigger batches, when fewer and larger files matter more than speed. |
| **A full rebuild in each run** | It takes two minutes, repairs old mistakes, and gives the same result when repeated. | Incremental loading, when reading everything takes too long or costs too much. |
| **Real keys, such as order_id and item_id together** | The key says exactly what a row is, and a check on it finds doubles at once. | Artificial numbers as keys, when joins must be short and fast. |
| **Type 2 for the area** | Q1 and Q7 need the area on the order date, and one restaurant moved in the middle of the three days. | Type 1, when nobody asks about the past. |
| **Type 1 for rating, cuisine and price** | No question needs an old rating, cuisine is defined by the latest list, and no price changed. | Type 2 for the price, as soon as prices change. |
| **Partition by order_date** | There are few dates, questions are often about days, and each new day is one new folder. | By month, when years of data would give thousands of small folders. |
| **Ready-made columns in fact_orders** | is_delivered, delivery_minutes and settled_amount_pkr are worked out once. So the seven queries stay short and need no warehouse table. | A separate fact table for payments, when one order can have several payments. |
| **Checks on keys, but not on unknown restaurants** | A file that is loaded twice shows up as double keys, and a broken link shows up as a missing parent. An order from a new restaurant is normal and must not stop the run. | Also check row counts and allowed values. Your gate needs this next. |
| **One retry for Glue, after 30 seconds** | Many cloud errors are gone after a moment. One retry repairs them, and a real error is still reported soon. | Several retries with longer and longer waits, called exponential backoff, for a service that is often busy. |
| **The hour of pickup in Q7** | The question is when riders are needed, and a rider is needed when the food is ready. | The hour of ordering, if you want to warn the kitchen and not the riders. |

Two more settings came from the manual or the kit, and you should still know the reason. The Firehose buffer of 60 seconds keeps the raw copy fresh. The partition key order_id, set in producer.py, keeps the messages of one order together.

## Where your design is weak, and what to say

Every design has weak points. A student who names one, explains it and says how to repair it looks strong. A student who denies it looks weak. For each point below, learn the honest answer and the better version.

| They ask | Your honest answer | The better version |
| --- | --- | --- |
| **Does your gate catch every bad file?** | No. It tests only keys. An empty warehouse, a negative price or a missing day would pass. | Add checks for row counts, allowed values and dates. |
| **The gate stops a run. What is in the warehouse now?** | The bad data, because Glue wrote it before the checks ran. The mart and the answers are still the good ones. | Write to a temporary folder, check there, then replace the warehouse. This is called write, audit, publish. |
| **Did your gate ever stop a run?** | Not in my evidence file. The failed runs stopped at Glue or at an SQL error. The gate let the data pass each time. | Test it on purpose: upload a payment file twice under a second name and show the stopped run. |
| **A new restaurant list arrives on 28 November. What happens?** | The Glue job would ignore it, because the code names the files of 22 and 25 November. | List the folder and take the files by the date in their name. |
| **The payment company adds one more column. What happens?** | The amounts stay correct, because I join by name. But my count looks only for wallet_provider, so the report would not mention the new column. | Compare each header with the list of known columns. |
| **A dish becomes more expensive. Is your revenue still right?** | Not for older orders, because I keep only the newest price. In my data no price changed, so my answers are right. | Keep a history of prices, as I do for areas. |
| **What does the owner see during a run?** | The dashboard keeps the last values. But each answer table is deleted and built again, so for a moment it is missing. | Build the new table beside the old one and switch at the end. |
| **Who tells you when a run fails at night?** | Nobody. I have to look. | A rule that sends me an e-mail through SNS when a run fails. |
| **Your Lambda functions wait for Athena. Is that good?** | It works, but I pay for a function that only waits, and it can run for 15 minutes at most. | Let Step Functions call Athena itself and wait with .sync. |
| **Do all your answers come from the mart?** | The seven answers do. The dq table also reads counts that Glue saved in the warehouse, because you can no longer see duplicates once they are removed. | Give these counts their own folder for monitoring. |
| **Is the live chart exact?** | No. It counts duplicates, and it leaves out restaurants that are not in the list yet. | Remember the event_ids of the last hours, for example in DynamoDB, and skip the ones already seen. |
| **How is customer data protected?** | The data has customer IDs, but no names or phone numbers. The bucket has the default settings: it is not public, and S3 encrypts new objects. | Small roles for each function, and a key of our own. |

### If they ask whether an AI helped you

Tell the truth. Your manual allows AI tools for code and documents, and it says that the design decisions must be your own. So say plainly what the tool did for you. Then take one decision and explain it in your own words: why one shard, why Type 2 for the area, why a full rebuild. If an idea came from the tool, say that too, and say why you agree with it.

When you do not know the answer

Say what you do know, and how you would find out. “I have not tested that. I would upload such a file and look at the run in Step Functions.” That is worth more than a guess.

## One long answer for a written exam

“Describe your pipeline and explain your design.” If this question comes, you need a page of text with a clear order. Learn the order of the seven paragraphs, and not the exact words. Add the sketch from the map if you have room.

My pipeline answers seven business questions for LahoreEats, a food delivery company. It has five stages: ingest, store, transform, serve and orchestrate.

**Ingest.** The app sends order events to a Kinesis data stream with one shard. One shard is enough, because the load is about 18 records per second and a shard takes 1,000. The stream has two consumers. Firehose saves an unchanged copy in raw/stream/. A Lambda function adds the area and the cuisine, writes the event to stream/enriched/ and sends a live metric. Restaurant lists, menus and payment files are uploaded unchanged to raw/batch/.

**Store.** One S3 bucket holds four layers: raw, warehouse, marts and serving. Nobody changes raw, so I can always build everything again. The other three layers are Parquet, because Athena then reads only the columns it needs.

**Transform.** A Glue job with Spark reads all raw files and builds nine tables in third normal form. It removes 440 duplicates by event_id, counts 643 late events, reads each payment file by its own header, and keeps the history of a restaurant’s area as SCD Type 2. Athena then builds a star schema with two fact tables and two dimension tables, and from it the seven answers.

**Orchestrate.** A new file in the settlements folder makes EventBridge start a Step Functions workflow. It runs the Glue job, eight quality checks, the mart, the answers and the dashboard step, in this order. A Choice state stops the run when a check fails, so a file that fails the checks never changes the answers. Every step replaces its old result, so a second run gives the same answers.

**Serve.** A last Lambda function sends the answers to CloudWatch as metrics, and a dashboard shows them beside the live chart.

**Limits.** My gate tests only keys, the warehouse is overwritten before the check, and nobody gets a message when a run fails. I would repair these three things first.

## Quiz: twenty-two questions

Choose an answer. You see at once if it is right, and why. Everything asked here is explained above.

### The correlation in Q6 is 0.44. Which sentence is correct?

Question 1 of 22, 0 right so far

## Viva practice

Here the page asks and you answer aloud. Then compare. The questions come from every exam answer in the chapters and from the list below. Mark each one honestly. Your marks stay in this browser.

Topic [ ] Skip the ones I know 0 of 108 known

Batch path

### Full rebuild or incremental?

I rebuild everything on each run. With 5,543 orders it takes two minutes, it is easy to reason about, and running it again gives the same result. The cost is that I read old data again. For millions of orders per day I would process only the new partition.

[Read the chapter](#batch)

### More questions, with short answers

These are not answered in a box above. Open one after you have tried it.

Big picture

What is the difference between OLTP and OLAP?

OLTP is many small reads and writes, such as saving one order. OLAP is few large questions that read many rows, such as revenue per area. My pipeline carries data from the first kind of system to the second.

Batch or stream: when do you use which?

A stream when the answer must be fresh within seconds or a minute, like my live chart. Batch when the answer must be exact and can wait, like the seven business answers. My design uses both.

Do you use ETL or ELT?

ELT. I load the files unchanged into raw and transform them afterwards with Glue and Athena. If I find a mistake in my cleaning, I correct the code and run it again from raw.

What is the Lambda architecture?

A design with two paths. A speed layer gives quick, rough results, a batch layer gives slow, exact ones, and a serving layer shows both. It has nothing to do with the AWS Lambda service.

What does serverless mean?

There are servers, but AWS runs them. I do not choose, start or repair a machine, and I pay only for what I use. Lambda, Glue, Athena and Step Functions are examples in my project.

What would you change for a thousand times more data?

More shards or on-demand mode for Kinesis, more Glue workers, and only the new day in each run instead of everything. I would also merge the small files in stream/enriched/. The layers, the tables and the workflow would stay.

Ingest

What is inside one Kinesis record?

The data, a partition key and a sequence number. My data is one JSON event. The producer adds two fields to it: batch_seq and sent_at. The key is the order_id. Kinesis gives the sequence number when the record arrives.

What happens if the producer stops halfway?

Nothing is lost. It writes down every batch it has sent, and continues with the next one when I start it again. If it stops after sending a batch and before writing that down, the batch goes out twice, and my duplicate removal takes care of it.

How do you get exact results when messages may come twice?

The delivery is at least once, so an event may arrive twice. But each event has its own event_id, and I keep only the first copy. So every event counts exactly once in the warehouse. Repeated delivery plus removing duplicates gives a correct result.

What happens if nobody reads the stream for two days?

After 24 hours Kinesis drops the oldest records, and they are gone. I could raise the retention to at most 365 days, which costs extra. In my pipeline, Firehose saves a copy within about a minute.

Why not a queue like SQS?

In a queue, a message disappears after one worker has handled it. I need two readers for the same events, Firehose and Lambda, and I want the order kept within an order_id. A stream gives me both.

How does Kinesis compare with Kafka?

The idea is the same: a log that several consumers can read again. A Kafka partition is like a Kinesis shard. Kafka is open source, and you run it yourself or rent it. Kinesis is run by AWS, so there is less to manage and less to tune.

Store

Why Parquet for the warehouse and the mart?

Parquet stores the data column by column. A query reads only the columns it needs, the files compress well, and the types are saved with the data. So Athena reads less, which makes it faster and cheaper.

What is partition pruning?

The table is split into folders by order_date. When a query asks for one date, Athena opens only that folder and ignores the rest.

Data lake or data warehouse: which one do you have?

A lake that behaves like a warehouse. All files lie in S3, which is a lake. On top I have clean tables with a schema that I query with SQL. Some people call this a lakehouse. A strict lakehouse also has transactions, through a table format such as Iceberg, and I do not have that.

Why S3, and not HDFS?

HDFS keeps the files on the machines of the cluster, so the cluster must stay on. With S3, storage and computing are separate. My Glue job runs for two minutes and disappears, and the data stays. Both can also grow independently.

What is in the database pb_bsse24004_raw?

Tables that describe the raw files, so that I can look at them with Athena. My Glue job does not use them. It reads the raw files directly from S3.

Live path

What is a cold start?

When a Lambda function has not run for a while, AWS must first prepare a place for it and load my code. That first call takes longer. For my live chart, which adds up whole minutes, it does not matter.

What does TRIM_HORIZON mean?

Start reading at the oldest record that is still in the stream. So I could add the Lambda trigger even after the producer had finished. LATEST would read only records that arrive from now on.

Why does the function remember the restaurant list for 60 seconds?

Otherwise it would read the same file from S3 again for every batch. The list changes rarely, so one minute is fresh enough. After a minute it looks again and finds a newer list if there is one.

How would you notice that Lambda is too slow for the stream?

With the CloudWatch metric IteratorAge. It shows how old a record is when the function reads it. If the number keeps growing, the function falls behind. Then I need bigger batches, a faster function or more shards.

Batch path

What are the driver and the executors in Spark?

The driver plans the work and hands it out. The executors do it, each on a part of the data. My Glue job has two workers: one runs the driver and one is the executor.

What is a shuffle, and where do you have one?

Rows move between workers so that rows with the same key end up together. My duplicate removal needs it, because equal event_ids must meet. Joins and groupings need it too. Steps with a shuffle are called wide, and steps without one, such as a filter, are called narrow. The shuffle is usually the slowest part.

What happens if a Spark worker dies in the middle?

Spark remembers how each part of the data was made. This record is called lineage. It makes the lost parts again on another worker, and the job goes on.

What does lazy evaluation mean?

Spark does not run each line at once. It collects the steps as a plan and starts only when I ask for a result, such as count or write. Before that, it can improve the plan.

What is a watermark, and why do you not have one?

In a pure stream, it is the rule for how long you wait for late events before you close a time window. My exact numbers come from the batch path, which reads all events in every run. So a late event is simply there in the next run.

What do you do with orders from an unknown restaurant?

I keep them. 106 orders came from three restaurants that joined after 22 November. When the list of 25 November is loaded, the next run finds their area and cuisine, because it rebuilds everything.

Why does your code read all CSV columns as text?

So that Spark does not guess. A guessed date could be moved into another time zone. I turn only the numbers into numbers: rating, price and amount. The dates stay as text in the form year, month, day, which also sorts correctly.

Data model

What is a primary key, and what is a foreign key?

A primary key names one row and is never repeated, like order_id in orders. A foreign key points to a row in another table, like restaurant_id in orders, which points to restaurants.

Why does order_items have a key of two columns?

One order has several dishes, and one dish is in many orders. Neither ID alone names a row. Together they do: this dish in this order.

Why are deliveries and cancellations separate tables?

An order is either delivered or cancelled. If both were in orders, many cells would always be empty. In separate tables, each row is complete: 5,010 deliveries and 533 cancellations.

Why keep order_events when you already have orders and deliveries?

It is the full history of every order. The other tables hold what I need today. With the events I can answer a new question tomorrow, for example how long restaurants take to accept an order.

Is your mart a star or a snowflake?

A star. The dimensions are flat: cuisine and area stand directly in dim_restaurant. In a snowflake, they would be split into more tables. One small link between dimensions exists, because dim_menu_item holds the restaurant_id, so that Q5 can show the restaurant.

Do you have surrogate keys?

No. A surrogate key is an artificial number for each version of a restaurant. I join with restaurant_id and the date range instead. With surrogate keys the join would be simpler, because the fact row would point straight to the right version.

What is SCD Type 3?

An extra column for the previous value, such as old_area beside area. It remembers only one change. I did not use it, because Type 2 keeps every version with its dates.

Answers

How do you know that your answers are right?

The numbers fit together. 5,010 delivered and 533 cancelled orders make 5,543. For every order, the dishes plus the fee equal the total in the event. The key checks found nothing. And my evidence was compared with the expected answers for my roll number.

Where does the price of a dish come from?

From the newest menu list. The order event holds only item IDs and quantities, so I multiply each quantity by the price in the list.

Why is the delivery fee not part of the revenue?

The manual defines food revenue as quantity times price for delivered orders. The fee pays for the ride and not for the food. The payment check in Q4 uses the full total, because that is what the customer paid.

Control and dashboard

What does idempotent mean?

You can do it again and the result stays the same. My Glue job overwrites its files, and every mart and answer table is deleted and built again. So a second run with the same files gives the same answers.

Where do you look when a run has failed?

First in Step Functions. The failed step is red and shows its error. Then in CloudWatch Logs, where the Glue job and the Lambda functions write their messages. If the numbers look wrong but nothing failed, I compare the layers with Athena, from serving back to raw.

Which kinds of data quality do you measure?

Uniqueness, with the primary keys. References, with the foreign keys. Completeness, with missing cuisines and missing payments. Timeliness, with late events. Agreement between two sources, with the wrong amounts. I do not test whether values make sense, for example a negative price.

Why does only the settlements folder start a run?

The payment file is the last thing to arrive for a day. When it is there, the events and the lists are there too. And one trigger per day means that two runs do not get in each other’s way.

What is a DAG?

A directed acyclic graph: steps with arrows between them, and no way back to an earlier step. My workflow has this shape. Tools like Airflow use the word for every workflow.

Why Step Functions and not Airflow?

Airflow is good for many large workflows on a timetable, but its scheduler must run all the time. Step Functions is serverless, starts from an event and costs nothing while it waits. For one short workflow, that fits better.

What is a dimension in CloudWatch? Is it the same as in a star schema?

No, only the word is the same. In CloudWatch it is a label on a metric, such as area = DHA. In a star schema it is a table that describes things, such as dim_restaurant.

What would you do with one more week?

First a check on row counts, because an empty warehouse passes my gate today. Then an e-mail when a run fails. Then Markdown tables with restaurant names on the dashboard, because that cost me marks.

## One page for the night before

Numbers prove that the pipeline is yours. If you can keep only five, keep these: 21,653 messages, 440 duplicates, 5,543 orders, 59 restaurants with 60 versions, and 45 orders that were never paid.

### The data

Batches, one every 20 s

60

Messages sent

21,653

Duplicates

440

Different messages

21,213

Orders

5,543

Delivered + cancelled

5,010 + 533

Dishes in orders

14,038

Payments in the files

2,729

Restaurants, with versions

59, 60

Dishes on all menus

807

### The settings

Kinesis

1 shard, 24 hours

One shard takes in

1,000 records or 1 MB per second

Your real load

18 records per second

Firehose writes after

5 MB or 60 s

Lambda is called after

50 records or 10 s

Glue

2 workers, G.1X

States in the workflow

8

Quality checks

3 primary + 5 foreign keys

### The dirt

Late messages

643

New restaurants, their orders

3, 106

Restaurant that moved

R150, 24 Nov

Restaurants without cuisine

3

Ratings that changed

5

File with a new column

25 November

Payments missing

45, PKR 141,195

Payments with wrong amount

27, PKR 2,050

### The answers

Q1 best area

Bahria Town, 22%

Q2 slowest, quickest

Desi 41.1, Chinese 37.8

Q3 most cancelled

Lahori Sajji Point, 21.43%

Q4 not paid, wrong

45 and 27

Q5 best dish

Chicken Karahi deal, PKR 223,260

Q6 correlation

0.44

Q7 DHA and Bahria Town

hour 22 and hour 21

### The last evening, in this order

1. Draw the pipeline on an empty page, with names and stages. Compare it with the map above.
2. Take order 00681 and write down 1NF, 2NF and 3NF for it.
3. Say the 30-second version aloud, twice.
4. Run the viva with only the questions you do not know yet.
5. Read the table of weak points once more. Then sleep.

### Three sentences to keep apart

Kinesis **holds** events. Firehose **delivers** them. Lambda **works** on them.

Step Functions **runs** the steps. EventBridge **starts** the run. The Choice state only **decides**.

Glue **builds** the warehouse. The Glue Data Catalog **describes** the tables. Athena **asks** them.

## All the words in one place

Find a word

Anti-join

Find rows that have no partner. LEFT JOIN, then keep the rows where the right side is NULL.

As-of join

A join that picks the version that was valid on a given date.

At least once

A message is never lost, but may arrive twice.

Athena

Runs SQL directly on files in S3. You pay by the amount of data it reads.

Batch

Collect data first, process it together later.

Boyce-Codd normal form, BCNF

A stricter 3NF. Every column that decides another one must be a key.

Bucket, object, key

The container in S3, a file inside it, and the full name of that file.

Buffer

A waiting place that is emptied when it is full or when a set time has passed.

Choice state

The “if” in Step Functions. It reads a value and picks the next step.

CloudWatch metric

A number over time, with a namespace, a name and dimensions as labels.

Cold start

The extra time a Lambda function needs when it has not run for a while.

Columnar format

A file that stores values column by column, such as Parquet.

Constellation

Several fact tables that share dimension tables.

Consumer, producer

The program that reads from a stream, and the program that writes to it.

CTAS

CREATE TABLE AS SELECT. Runs a query and saves the result as a table.

DAG

Steps with arrows and no way back. The shape of most workflows.

Data lake

A cheap store for files of every kind, in their original form.

Data mart

A small part of the data, shaped for certain questions.

Data warehouse

A store of clean, structured tables made for questions.

Decoupling

Sender and receiver do not wait for each other and do not need to know each other.

Denormalized

Some data is repeated on purpose, so that questions need fewer joins.

Dimension table

Describes who, what and where. You group and filter by it.

Driver, executor

In Spark, the one that plans, and the ones that work.

Durability

The promise that stored data does not get lost.

ELT, ETL

Load first and transform later, or transform first and load later.

Encryption at rest, in transit

Data is unreadable on the disk, and on its way through the network.

Enhanced fan-out

A paid Kinesis option that gives one consumer its own 2 MB per second.

Event

A record of something that happened at a certain time. It never changes.

Event source mapping

The link that reads from a stream and calls a Lambda function with small batches.

Event time, processing time

When it happened, and when it reached you.

EventBridge rule

Waits for events that match a pattern and starts a target.

Exponential backoff

Try again after waits that get longer each time.

Fact table

Records what happened, with numbers you can add up.

Fan-out in a join

One row becomes several because it matches several rows. Sums then come out too high.

First normal form, 1NF

One value in each cell, and a key for each row.

Foreign key

A column that points to a row in another table.

Full rebuild

Make everything again from raw in each run.

Functional dependency

X → Y. If you know X, you know Y.

Glue

A Spark service without your own servers, and the Data Catalog that describes tables.

Grain

What one row of a table stands for.

Half-open interval

The start date belongs to the period, the end date does not.

HDFS

The file system of Hadoop. It keeps files on the machines of the cluster.

Hot shard

One shard gets much more than the others, usually because of a poor partition key.

IAM role

A badge that a service puts on. Policies say which doors it opens.

Idempotent

You can repeat it and the result stays the same.

Incremental load

Process only the new data and add it to the old.

Infrastructure as code

Build cloud services from a script or a template instead of clicking.

Iterator age

How old a stream record is when a consumer reads it. If it grows, the consumer is too slow.

Kappa architecture

Only a stream path. To calculate again, you replay the stream.

Lambda architecture

A fast path and an exact path side by side, with a layer that serves both.

Late event

An event that arrives after newer ones.

Lazy evaluation

Spark plans first and works only when a result is needed.

Least privilege

Give each role only the rights it needs.

Lineage

The record of how data was made. Spark uses it to make lost parts again.

Medallion layers

Bronze, silver, gold: raw, cleaned, ready to use.

Metadata

Data about data: names, columns, types, places.

OLTP, OLAP

Many small transactions, or few large questions.

Orchestration

One conductor starts the steps in the right order and watches them.

Parquet

A compressed file format that stores columns together and knows their types.

Partition in Spark

One pile of rows that one task works on.

Partition key

In Kinesis, the text whose hash decides the shard.

Partition of a table

A folder that holds all rows with one value, such as one date.

Partition pruning

Reading only the folders that a query needs.

Pearson correlation

A number from −1 to +1 that says how well two things rise and fall together along a line.

Prefix

The beginning of a key in S3. It works like a folder.

Primary key

The column, or columns, that name one row and never repeat.

Provisioned, on-demand

You choose the capacity, or AWS adjusts it.

Quality gate

A point where the run stops if a check fails.

Retention

How long a stream keeps its records.

SCD Type 1, 2, 3

Overwrite the old value, add a new row with dates, or keep the old value in an extra column.

Schema evolution

The columns of incoming data change over time.

Schema on read, on write

Apply the columns when you read, or check them before you store.

Second normal form, 2NF

No column depends on only a part of the key.

Sequence number

The number Kinesis gives a record. It shows the order inside a shard.

Shard

One lane of a Kinesis stream, with a fixed capacity.

Shuffle

Moving rows between workers so that equal keys meet.

Small files problem

Many tiny files take longer to read than a few big ones.

Snapshot

A full copy of a list at one moment.

Snowflake schema

A star whose dimensions are split into further tables.

Spark

A system that splits large work over many computers and keeps data in memory.

Star schema

Fact tables in the middle, dimension tables around them.

State machine

A workflow made of states. Step Functions runs it.

Surrogate key

An artificial number that names a row, used instead of a real-world ID.

Third normal form, 3NF

No column depends on another column that is not a key.

Throttling

A service refuses requests because you are over its limit. Wait and try again.

Transitive dependency

A → B → C. C depends on the key only through B.

Trigger

The thing that wakes a function or starts a workflow.

View

A saved query. It runs again each time you use it.

Watermark

The rule for how long a stream system waits for late events.

Window function

Adds a value to each row by looking at related rows, such as ROW_NUMBER or LEAD.

Write, audit, publish

Write to a temporary place, check, and only then replace the real table.

### Where the facts come from

Your numbers come from your data kit, your answer tables and your evidence file. The project rules come from your manual and its appendix. The AWS facts were checked in these pages:

- [Kinesis Data Streams: concepts](https://docs.aws.amazon.com/streams/latest/dev/key-concepts.html) and [limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Kinesis: how long records are kept](https://docs.aws.amazon.com/streams/latest/dev/kinesis-extended-retention.html)
- [Kinesis: what the consumer count means](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_StreamDescriptionSummary.html)
- [Firehose: buffer size and time](https://docs.aws.amazon.com/firehose/latest/APIReference/API_BufferingHints.html)
- [Lambda with Kinesis](https://docs.aws.amazon.com/lambda/latest/dg/with-kinesis.html) and [Lambda retries](https://docs.aws.amazon.com/lambda/latest/dg/invocation-retries.html)
- [S3 events in EventBridge](https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-event-notifications-eventbridge.html) and [S3 security defaults](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html)
- [Glue workers](https://docs.aws.amazon.com/glue/latest/dg/worker-types.html) and [Glue job settings](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [Athena: CTAS](https://docs.aws.amazon.com/athena/latest/ug/ctas-considerations-limitations.html), [DROP TABLE](https://docs.aws.amazon.com/athena/latest/ug/drop-table.html) and [table names](https://docs.aws.amazon.com/athena/latest/ug/tables-databases-columns-names.html)
- [Step Functions: Standard and Express](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)
- [CloudWatch concepts](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/cloudwatch_concepts.html)