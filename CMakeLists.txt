idf_component_register(
    SRCS
        "src/mqtt_codec.cc"
        "src/MqttClient.cc"
    INCLUDE_DIRS
        "include"
    PRIV_INCLUDE_DIRS
        "src"
    REQUIRES
        "my-asynctcp"   # net::ITransport / AsyncClient
        "my-tls"        # TlsClient / TlsClientStage
        "my-background" # MyBackground 任务投递
)
