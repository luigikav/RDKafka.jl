module RDKafka
using librdkafka_jll

export KafkaProducer,
    KafkaConsumer,
    KafkaClient,
    produce,
    flush,
    subscribe,
    seek,
    position,
    assign_beginning!,
    assign,
    commit,
    poll

include("core.jl")

end # module
