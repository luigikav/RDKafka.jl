using RDKafka

group_id = "my-consumer-group"

conf = Dict(
    "bootstrap.servers" => "te-test-vm-app-01.mgt:9092",
    "group.id" => group_id,
    "auto.offset.reset" => "earliest",
    "debug" => "consumer,protocol",
    "log.queue" => "true"
)
c = KafkaConsumer(conf; err_cb=(err, reason)->@warn("Kafka error", err, reason))
parlist = [("quickstart-events", 0)]
RDKafka.assign(c, [("quickstart-events", 0)]; offset=:end)
pos = RDKafka.position(c)
timeout_ms = 1000
# RDKafka.seek(c, 0, 5000)
while true
    msg = poll(String, String, c, timeout_ms)
    if msg === nothing || msg.payload === nothing
        continue
    end
    @show(msg)
    RDKafka.commit(c)
end