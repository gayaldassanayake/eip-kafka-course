# Section 04 — Message Translator

> EIP: **Message Translator**

## Scenario

A B2B partner sends you orders as XML to a topic they control. Your downstream services speak JSON only. Rather than teaching every consumer to parse two formats, you put a **Message Translator** between the partner's topic and your canonical topic.

```
partner-orders-xml  →  [translator]  →  orders-canonical
```

The translator does three things:
1. Parse XML
2. Map fields to your canonical schema
3. Publish the canonical event

This is *the* most pragmatic EIP — it lets you isolate format chaos at the edges of your system.

## What you'll learn

- Encoder/decoder discipline at system boundaries
- How to chain "read from topic A, write to topic B" cleanly
- Why this beats a shared schema imposed on partners

## Acceptance criteria

The test publishes 5 XML orders. Your translator must publish 5 corresponding canonical-JSON orders on `orders-canonical` with the field mapping defined in `internal/translator/translator.go`.

## Topics

```
partner-orders-xml  (3 partitions)
orders-canonical    (3 partitions)
```

## Your task

- `internal/translator/translator.go` — implement `TranslateXML(xmlBytes []byte) ([]byte, error)`
- `cmd/bridge/main.go` — read from `partner-orders-xml`, translate, publish to `orders-canonical`
