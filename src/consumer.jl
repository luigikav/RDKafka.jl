## consumer

mutable struct PartitionList
    rkparlist::Ptr{CKafkaTopicPartitionList}
end

function PartitionList()
    ptr = kafka_topic_partition_list_new()
    parlist = PartitionList(ptr)
    finalizer(parlist -> begin
        if parlist.rkparlist != Ptr{CKafkaTopicPartitionList}(0)
            kafka_topic_partition_list_destroy(parlist.rkparlist)
            parlist.rkparlist = Ptr{CKafkaTopicPartitionList}(0)
        end
    end, parlist)
    return parlist
end


mutable struct KafkaConsumer
    client::KafkaClient
    parlist::PartitionList
end


function KafkaConsumer(conf::Dict; dr_cb=nothing, err_cb=nothing)
    @assert haskey(conf, "bootstrap.servers") "`bootstrap.servers` should be specified in conf"
    @assert haskey(conf, "group.id") "`group.id` should be specified in conf"
    client = KafkaClient(KAFKA_TYPE_CONSUMER, conf; dr_cb=dr_cb, err_cb=err_cb)
    parlist = PartitionList()
    return KafkaConsumer(client, parlist)
end


function KafkaConsumer(bootstrap_servers::String, group_id::String, conf::Dict=Dict(); dr_cb=nothing, err_cb=nothing)
    conf["bootstrap.servers"] = bootstrap_servers
    conf["group.id"] = group_id
    return KafkaConsumer(conf; dr_cb=dr_cb, err_cb=err_cb)
end


function Base.show(io::IO, c::KafkaConsumer)
    group_id = c.client.conf["group.id"]
    bootstrap_servers = c.client.conf["bootstrap.servers"]
    print(io, "KafkaConsumer($group_id @ $bootstrap_servers)")
end


function subscribe(c::KafkaConsumer, topic_partitions::Vector{Tuple{String, Int}})
    rkparlist = c.parlist.rkparlist
    for (topic, _) in topic_partitions
        kafka_topic_partition_list_add(rkparlist, topic, -1)
    end
    kafka_subscribe(c.client.rk, rkparlist)
    _wait_for_assignment!(c, 5000)
    if haskey(c.client.conf, "auto.offset.reset") && c.client.conf["auto.offset.reset"] == "earliest"
        assign_beginning!(c)
    end
end

function _wait_for_assignment!(c::KafkaConsumer, timeout_ms::Int)
    deadline = time() + (timeout_ms / 1000)
    while time() < deadline
        rkparlist = assignment!(c)
        if rkparlist != Ptr{CKafkaTopicPartitionList}(0)
            tpl = unsafe_load(rkparlist)::CKafkaTopicPartitionList
            if tpl.cnt > 0
                return
            end
        end
        kafka_consumer_poll(c.client.rk, 100)
    end
end

function assignment!(c::KafkaConsumer)
    new_ptr = kafka_assignment(c.client.rk)
    old_ptr = c.parlist.rkparlist
    if old_ptr != Ptr{CKafkaTopicPartitionList}(0) && old_ptr != new_ptr
        kafka_topic_partition_list_destroy(old_ptr)
    end
    c.parlist.rkparlist = new_ptr
    return new_ptr
end

function offsets_for_timestamp(c::KafkaConsumer, timestamp::Int64, timeout::Int=1000)
    _wait_for_assignment!(c, timeout)
    assigned_ptr = assignment!(c)
    atpl = unsafe_load(assigned_ptr)::CKafkaTopicPartitionList
    if atpl.cnt == 0
        error("No partitions assigned within $(timeout) ms. Ensure subscription succeeded and try again.")
    end
    query = kafka_topic_partition_list_new(atpl.cnt)
    qtpl = unsafe_load(query)::CKafkaTopicPartitionList
    for i in 1:atpl.cnt
        e = unsafe_load(atpl.elems, i)
        kafka_topic_partition_list_add(query, unsafe_string(e.topic), e.partition)
    end
    qtpl = unsafe_load(query)::CKafkaTopicPartitionList
    for i in 1:qtpl.cnt
        e = unsafe_load(qtpl.elems, i)
        e.offset = timestamp
        unsafe_store!(qtpl.elems, e, i)
    end
    kafka_offsets_for_times(c.client.rk, query, timeout)
    return query
end

function seek(c::KafkaConsumer, timestamp::Int64, timeout::Int=1000)
    query = offsets_for_timestamp(c, timestamp, timeout)
    qtpl = unsafe_load(query)::CKafkaTopicPartitionList
    for i in 1:qtpl.cnt
        e = unsafe_load(qtpl.elems, i)
        topic = unsafe_string(e.topic)
        kt = KafkaTopic(c.client, topic, Dict())
        kafka_seek(kt.rkt, e.partition, e.offset, timeout)
    end
    kafka_topic_partition_list_destroy(query)
end

function position(c::KafkaConsumer; refresh_assignment::Bool=true)
    rkparlist = refresh_assignment ? assignment!(c) : c.parlist.rkparlist
    kafka_position(c.client.rk, rkparlist)
    tpl = unsafe_load(rkparlist)::CKafkaTopicPartitionList
    pos = Dict{Tuple{String,Int32}, Int64}()
    for i in 1:tpl.cnt
        e = unsafe_load(tpl.elems, i)
        pos[(unsafe_string(e.topic), e.partition)] = e.offset
    end
    return pos
end

function assign(c::KafkaConsumer, topic_partitions::Vector{Tuple{String,Int}}; offset=:stored)
    rkparlist = kafka_topic_partition_list_new(length(topic_partitions))
    for (topic, partition) in topic_partitions
        kafka_topic_partition_list_add(rkparlist, topic, partition)
    end
    off =
        offset === :stored ? RD_KAFKA_OFFSET_STORED :
        offset === :beginning ? RD_KAFKA_OFFSET_BEGINNING :
        offset === :end ? RD_KAFKA_OFFSET_END :
        error("Unsupported offset: $offset. Use :stored, :beginning or :end")
    tpl = unsafe_load(rkparlist)::CKafkaTopicPartitionList
    for i in 1:tpl.cnt
        e = unsafe_load(tpl.elems, i)
        e.offset = off
        unsafe_store!(tpl.elems, e, i)
    end
    old_ptr = c.parlist.rkparlist
    c.parlist.rkparlist = rkparlist
    if old_ptr != Ptr{CKafkaTopicPartitionList}(0) && old_ptr != rkparlist
        kafka_topic_partition_list_destroy(old_ptr)
    end
    kafka_assign(c.client.rk, rkparlist)
    kafka_consumer_poll(c.client.rk, 0)
end

function assign_beginning!(c::KafkaConsumer; timeout::Int=5000)
    _wait_for_assignment!(c, timeout)
    rkparlist = assignment!(c)
    tpl = unsafe_load(rkparlist)::CKafkaTopicPartitionList
    for i in 1:tpl.cnt
        e = unsafe_load(tpl.elems, i)
        topic = unsafe_string(e.topic)
        kt = KafkaTopic(c.client, topic, Dict())
        kafka_seek(kt.rkt, e.partition, RD_KAFKA_OFFSET_BEGINNING, timeout)
    end
end

function poll(::Type{K}, ::Type{P}, c::KafkaConsumer, timeout::Int=1000) where {K,P}
    c_msg_ptr = kafka_consumer_poll(c.client.rk, timeout)
    if c_msg_ptr != nothing
        c_msg = unsafe_load(c_msg_ptr)
        msg = Message{K,P}(c_msg)
        kafka_message_destroy(c_msg_ptr)
        return msg
    else
        return nothing
    end
end


poll(c::KafkaConsumer, timeout::Int=1000) = poll(Vector{UInt8}, Vector{UInt8}, c, timeout)

function commit(c::KafkaConsumer; async::Bool=false, retries::Int=3, backoff_ms::Int=200)
    last_rc = RD_KAFKA_RESP_ERR_NO_ERROR
    for attempt in 0:retries
        rc = kafka_commit_current_rc(c.client.rk, async ? 1 : 0)
        last_rc = rc
        if rc == RD_KAFKA_RESP_ERR_NO_ERROR
            return true
        end
        if rc == RD_KAFKA_RESP_ERR_GROUP_COORDINATOR_NOT_AVAILABLE ||
           rc == RD_KAFKA_RESP_ERR_NOT_COORDINATOR_FOR_GROUP ||
           rc == RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT ||
           rc == RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS ||
           rc == RD_KAFKA_RESP_ERR__TRANSPORT ||
           rc == RD_KAFKA_RESP_ERR__TIMED_OUT ||
           rc == RD_KAFKA_RESP_ERR__WAIT_COORD ||
           rc == RD_KAFKA_RESP_ERR__IN_PROGRESS ||
           rc == RD_KAFKA_RESP_ERR__PREV_IN_PROGRESS ||
           rc == RD_KAFKA_RESP_ERR__STATE
            kafka_consumer_poll(c.client.rk, min(backoff_ms, 500))
            sleep(backoff_ms / 1000)
            continue
        else
            error("commit failed with error $rc")
        end
    end
    error("commit failed after retries with last error $last_rc")
end
