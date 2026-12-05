# Указатель публичных исходников и истории

[README](../README.md) · [Числовые результаты](MEASUREMENTS.md)

| Срез | Источник → DropConnect | Отличия |
|---|---|---:|
| Xray | [XTLS v26.11.9](https://github.com/XTLS/Xray-core/tree/676eaf66f8f05d4d558ee7a74b4736623d3feeb9) → [публичная интеграция](https://github.com/MrFaDeveloper/Xray-core/commit/2bb4052b817d671b05135aa473122c642158b5f7) | 103 файлов |
| QUIC | [HyNetworks QUIC](https://github.com/HyNetworks/quic-go/commit/184d081eef3e9edd5cb7c0ddf2460c91f2e6adb1) → [публичная история](https://github.com/MrFaDeveloper/Xray-core/commit/6b8d255a12a452b51a084527eb474523644e775c) | 16 файлов |

Встроенный каталог `third_party/quic-go` имеет tree SHA `aa13eb2a976ffd1e3d181df94027840f5939f5c3`, одинаковый для опубликованной зависимости и использованной в интеграционной сборке. Новый корень Xray сохраняет прежнюю историю публичного форка. В коммитах переноса сохранены даты автора и коммита, а адресные и служебные поля заменены нейтральными данными. Указатель закреплён на кодовом срезе перед этим документационным коммитом.

```bash
git diff --stat 676eaf66 2bb4052b -- . ':!third_party/quic-go'
git diff --stat 184d081e 6b8d255a
git for-each-ref --format='%(authordate:iso-strict) %(objectname) %(refname:short)' refs/tags/archive/
```

## Срез внешних исходников

Для этих пяти форков получены реальные Git-деревья. Общую базу считали с веткой XTLS `main`, закреплённой на [`919d0ae8eb54`](https://github.com/XTLS/Xray-core/commit/919d0ae8eb54b1f4728ce68bef629840b570bb6b). Число коммитов — размер `merge-base..ревизия` с учётом merge-коммитов. У каждого форка своя точка расхождения, поэтому это показатель формы истории, а не количества функций или качества реализации.

| Форк | Ревизия | Общий предок с XTLS main | Коммитов от базы | Пример проверяемой правки |
|---|---|---|---:|---|
| GFW-knocker | `ddc03ea3912b` | `74cbdf46d817` | 190 | [Изменение транспорта tcplane](https://github.com/GFW-knocker/Xray-core/commit/27ac647f) |
| Jolymmiles | `e4b6136b6468` | `676eaf66f8f0` | 950 | [Исправления XHTTP и H2 в истории релизов](https://github.com/Jolymmiles/Xray-core/releases) |
| patterniha | `15494e07126f` | `919d0ae8eb54` | 162 | [Срок первого чтения VLESS](https://github.com/patterniha/Xray-core/commit/65e506db) |
| UwURay | `927d3d34dadb` | `676eaf66f8f0` | 31 | [Опция проверки REALITY](https://github.com/MakostaDev/UwURay/commit/5939fde1) |
| Amnezia Xray | `cb4718de3622` | `a4a3dff5b20c` | 16 | [Сохранение fwmark в FinalMask](https://github.com/amnezia-vpn/amnezia-xray-core/commit/f9e51913) |

Отдельные точки отсчёта — [upstream quic-go](https://github.com/quic-go/quic-go), его [линия HyNetworks для Hysteria](https://github.com/HyNetworks/quic-go/tree/184d081eef3e9edd5cb7c0ddf2460c91f2e6adb1) и [публичная линия DropConnect](https://github.com/MrFaDeveloper/Xray-core/tree/7ecd59c7e0303e977b97ee70dadf97a817e653fe). Для [Medium1992](https://github.com/Medium1992/Xray-core-fork/tree/c43329000d7117ccbcd5112d60dd622144a93bcc) сверена ревизия и опубликованные материалы релизов.

## Пофайловое сравнение

<details>
<summary>Xray — 103 файлов</summary>

| Изменение | Файл |
|---|---|
| M | [`app/dispatcher/default.go`](../app/dispatcher/default.go) |
| A | [`app/dispatcher/egress.go`](../app/dispatcher/egress.go) |
| A | [`app/dispatcher/egress_test.go`](../app/dispatcher/egress_test.go) |
| A | [`app/dispatcher/handoff_error.go`](../app/dispatcher/handoff_error.go) |
| A | [`app/dispatcher/handoff_error_test.go`](../app/dispatcher/handoff_error_test.go) |
| A | [`app/dispatcher/node_route_test.go`](../app/dispatcher/node_route_test.go) |
| A | [`app/dispatcher/onion.go`](../app/dispatcher/onion.go) |
| M | [`app/dns/nameserver_doh_test.go`](../app/dns/nameserver_doh_test.go) |
| M | [`app/dns/nameserver_quic_test.go`](../app/dns/nameserver_quic_test.go) |
| M | [`app/proxyman/inbound/worker.go`](../app/proxyman/inbound/worker.go) |
| M | [`app/proxyman/outbound/handler.go`](../app/proxyman/outbound/handler.go) |
| M | [`app/stats/command/command.go`](../app/stats/command/command.go) |
| M | [`app/stats/command/command_test.go`](../app/stats/command/command_test.go) |
| M | [`app/stats/counter.go`](../app/stats/counter.go) |
| A | [`app/stats/route_users.go`](../app/stats/route_users.go) |
| A | [`app/stats/route_users_test.go`](../app/stats/route_users_test.go) |
| M | [`app/stats/stats.go`](../app/stats/stats.go) |
| A | [`app/stats/user_counters_internal_test.go`](../app/stats/user_counters_internal_test.go) |
| A | [`app/stats/user_counters_test.go`](../app/stats/user_counters_test.go) |
| A | [`app/userprio/prio.go`](../app/userprio/prio.go) |
| A | [`app/userprio/prio_test.go`](../app/userprio/prio_test.go) |
| A | [`app/wlquota/lock_unix.go`](../app/wlquota/lock_unix.go) |
| A | [`app/wlquota/lock_windows.go`](../app/wlquota/lock_windows.go) |
| A | [`app/wlquota/wlquota.go`](../app/wlquota/wlquota.go) |
| A | [`app/wlquota/wlquota_test.go`](../app/wlquota/wlquota_test.go) |
| M | [`common/buf/buffer.go`](../common/buf/buffer.go) |
| A | [`common/buf/coalesce.go`](../common/buf/coalesce.go) |
| A | [`common/buf/coalesce_bench_test.go`](../common/buf/coalesce_bench_test.go) |
| A | [`common/buf/coalesce_test.go`](../common/buf/coalesce_test.go) |
| M | [`common/buf/io.go`](../common/buf/io.go) |
| A | [`common/buf/owned_batch_test.go`](../common/buf/owned_batch_test.go) |
| A | [`common/buf/timeout_wrapper_test.go`](../common/buf/timeout_wrapper_test.go) |
| A | [`common/egresspolicy/evaluate.go`](../common/egresspolicy/evaluate.go) |
| A | [`common/egresspolicy/policy.go`](../common/egresspolicy/policy.go) |
| A | [`common/egresspolicy/policy_test.go`](../common/egresspolicy/policy_test.go) |
| M | [`common/mux/client.go`](../common/mux/client.go) |
| A | [`common/mux/route_tracking_test.go`](../common/mux/route_tracking_test.go) |
| M | [`common/mux/session.go`](../common/mux/session.go) |
| A | [`common/routepresence/routepresence.go`](../common/routepresence/routepresence.go) |
| A | [`common/routepresence/routepresence_test.go`](../common/routepresence/routepresence_test.go) |
| M | [`common/session/session.go`](../common/session/session.go) |
| M | [`core/core.go`](../core/core.go) |
| M | [`go.mod`](../go.mod) |
| M | [`infra/conf/transport_finalmask.go`](../infra/conf/transport_finalmask.go) |
| A | [`infra/conf/transport_finalmask_quic_test.go`](../infra/conf/transport_finalmask_quic_test.go) |
| M | [`main/run.go`](../main/run.go) |
| A | [`main/zz_benchprof.go`](../main/zz_benchprof.go) |
| A | [`proxy/freedom/checked_targets_test.go`](../proxy/freedom/checked_targets_test.go) |
| A | [`proxy/freedom/dial_limit.go`](../proxy/freedom/dial_limit.go) |
| A | [`proxy/freedom/dial_limit_test.go`](../proxy/freedom/dial_limit_test.go) |
| M | [`proxy/freedom/freedom.go`](../proxy/freedom/freedom.go) |
| M | [`proxy/hysteria/client.go`](../proxy/hysteria/client.go) |
| M | [`proxy/hysteria/server.go`](../proxy/hysteria/server.go) |
| A | [`proxy/hysteria/udp_reader_test.go`](../proxy/hysteria/udp_reader_test.go) |
| M | [`proxy/vless/inbound/inbound.go`](../proxy/vless/inbound/inbound.go) |
| A | [`proxy/vless/inbound/inbound_early_buffer_test.go`](../proxy/vless/inbound/inbound_early_buffer_test.go) |
| A | [`testing/scenarios/egress_policy_test.go`](../testing/scenarios/egress_policy_test.go) |
| A | [`testing/scenarios/userprio_test.go`](../testing/scenarios/userprio_test.go) |
| M | [`testing/scenarios/vless_test.go`](../testing/scenarios/vless_test.go) |
| A | [`testing/scenarios/wlquota_test.go`](../testing/scenarios/wlquota_test.go) |
| A | [`testing/scenarios/xhttp_handshake_test.go`](../testing/scenarios/xhttp_handshake_test.go) |
| M | [`transport/internet/config.pb.go`](../transport/internet/config.pb.go) |
| M | [`transport/internet/config.proto`](../transport/internet/config.proto) |
| M | [`transport/internet/finalmask/filter/config.go`](../transport/internet/finalmask/filter/config.go) |
| M | [`transport/internet/finalmask/filter/filter.go`](../transport/internet/finalmask/filter/filter.go) |
| A | [`transport/internet/finalmask/filter/packetconn_oob.go`](../transport/internet/finalmask/filter/packetconn_oob.go) |
| A | [`transport/internet/finalmask/filter/packetconn_oob_test.go`](../transport/internet/finalmask/filter/packetconn_oob_test.go) |
| A | [`transport/internet/finalmask/filter/packetconn_other.go`](../transport/internet/finalmask/filter/packetconn_other.go) |
| A | [`transport/internet/finalmask/filter/packetconn_quic_test.go`](../transport/internet/finalmask/filter/packetconn_quic_test.go) |
| A | [`transport/internet/hysteria/application_idle.go`](../transport/internet/hysteria/application_idle.go) |
| A | [`transport/internet/hysteria/application_idle_test.go`](../transport/internet/hysteria/application_idle_test.go) |
| M | [`transport/internet/hysteria/conn.go`](../transport/internet/hysteria/conn.go) |
| A | [`transport/internet/hysteria/conn_limit.go`](../transport/internet/hysteria/conn_limit.go) |
| A | [`transport/internet/hysteria/conn_limit_test.go`](../transport/internet/hysteria/conn_limit_test.go) |
| M | [`transport/internet/hysteria/hub.go`](../transport/internet/hysteria/hub.go) |
| A | [`transport/internet/hysteria/listener_close_test.go`](../transport/internet/hysteria/listener_close_test.go) |
| A | [`transport/internet/hysteria/masquerade_congestion_test.go`](../transport/internet/hysteria/masquerade_congestion_test.go) |
| M | [`transport/internet/splithttp/connection.go`](../transport/internet/splithttp/connection.go) |
| M | [`transport/internet/splithttp/dialer.go`](../transport/internet/splithttp/dialer.go) |
| A | [`transport/internet/splithttp/download_shaping.go`](../transport/internet/splithttp/download_shaping.go) |
| A | [`transport/internet/splithttp/download_shaping_test.go`](../transport/internet/splithttp/download_shaping_test.go) |
| M | [`transport/internet/splithttp/hub.go`](../transport/internet/splithttp/hub.go) |
| A | [`transport/internet/splithttp/route_state.go`](../transport/internet/splithttp/route_state.go) |
| A | [`transport/internet/splithttp/route_state_test.go`](../transport/internet/splithttp/route_state_test.go) |
| A | [`transport/internet/splithttp/session_expiry_test.go`](../transport/internet/splithttp/session_expiry_test.go) |
| A | [`transport/internet/splithttp/session_reaping_test.go`](../transport/internet/splithttp/session_reaping_test.go) |
| A | [`transport/internet/splithttp/session_retention_bench_test.go`](../transport/internet/splithttp/session_retention_bench_test.go) |
| M | [`transport/internet/splithttp/splithttp_test.go`](../transport/internet/splithttp/splithttp_test.go) |
| A | [`transport/internet/splithttp/uplink_chunks_test.go`](../transport/internet/splithttp/uplink_chunks_test.go) |
| A | [`transport/internet/splithttp/upload_heap_test.go`](../transport/internet/splithttp/upload_heap_test.go) |
| A | [`transport/internet/splithttp/upload_padding_lifetime_test.go`](../transport/internet/splithttp/upload_padding_lifetime_test.go) |
| M | [`transport/internet/splithttp/upload_queue.go`](../transport/internet/splithttp/upload_queue.go) |
| A | [`transport/internet/splithttp/upload_queue_bench_test.go`](../transport/internet/splithttp/upload_queue_bench_test.go) |
| A | [`transport/internet/splithttp/upload_queue_ordered_test.go`](../transport/internet/splithttp/upload_queue_ordered_test.go) |
| A | [`transport/internet/splithttp/upload_queue_pool_test.go`](../transport/internet/splithttp/upload_queue_pool_test.go) |
| A | [`transport/internet/splithttp/upload_queue_reject_test.go`](../transport/internet/splithttp/upload_queue_reject_test.go) |
| A | [`transport/internet/splithttp/write_coalesce_env.go`](../transport/internet/splithttp/write_coalesce_env.go) |
| A | [`transport/internet/splithttp/write_coalescer.go`](../transport/internet/splithttp/write_coalescer.go) |
| A | [`transport/internet/tls/cert_index_test.go`](../transport/internet/tls/cert_index_test.go) |
| A | [`transport/internet/tls/certificate_order_internal_test.go`](../transport/internet/tls/certificate_order_internal_test.go) |
| M | [`transport/internet/tls/config.go`](../transport/internet/tls/config.go) |
| A | [`transport/internet/tls/config_reload_test.go`](../transport/internet/tls/config_reload_test.go) |
| M | [`transport/internet/tls/ech_test.go`](../transport/internet/tls/ech_test.go) |

</details>

<details>
<summary>QUIC — 16 файлов</summary>

| Изменение | Файл |
|---|---|
| M | [`connection.go`](../third_party/quic-go/connection.go) |
| A | [`connection_terminal_ownership_test.go`](../third_party/quic-go/connection_terminal_ownership_test.go) |
| M | [`connection_test.go`](../third_party/quic-go/connection_test.go) |
| A | [`queue_reject_ownership_test.go`](../third_party/quic-go/queue_reject_ownership_test.go) |
| M | [`send_queue.go`](../third_party/quic-go/send_queue.go) |
| A | [`send_queue_ownership_test.go`](../third_party/quic-go/send_queue_ownership_test.go) |
| M | [`server.go`](../third_party/quic-go/server.go) |
| M | [`server_test.go`](../third_party/quic-go/server_test.go) |
| M | [`sys_conn.go`](../third_party/quic-go/sys_conn.go) |
| A | [`sys_conn_adaptive_rx_linux_test.go`](../third_party/quic-go/sys_conn_adaptive_rx_linux_test.go) |
| A | [`sys_conn_gro_linux.go`](../third_party/quic-go/sys_conn_gro_linux.go) |
| A | [`sys_conn_gro_linux_test.go`](../third_party/quic-go/sys_conn_gro_linux_test.go) |
| A | [`sys_conn_gro_nonlinux.go`](../third_party/quic-go/sys_conn_gro_nonlinux.go) |
| M | [`sys_conn_oob.go`](../third_party/quic-go/sys_conn_oob.go) |
| M | [`transport.go`](../third_party/quic-go/transport.go) |
| A | [`transport_rx_ownership_test.go`](../third_party/quic-go/transport_rx_ownership_test.go) |

</details>

## История проектных коммитов

Указаны оба времени Git. В списке Xray перечислены коммиты собственной линии и исторических веток поверх официальной родословной. Для QUIC здесь перечислены изменения поверх закреплённой версии HyNetworks.

<details>
<summary>Собственная история Xray и его исследовательские ветки — 97 коммитов</summary>

| Коммит | Дата автора | Дата коммита | Изменение |
|---|---|---|---|
| [`2bb4052b817d`](https://github.com/MrFaDeveloper/Xray-core/commit/2bb4052b817d671b05135aa473122c642158b5f7) | `2026-12-05T12:38:56+03:00` | `2026-12-05T12:38:56+03:00` | Включить закреплённый форк QUIC в сборку Xray |
| [`a655da443c03`](https://github.com/MrFaDeveloper/Xray-core/commit/a655da443c035ec52d74245fd43ff9a81f401bf0) | `2026-12-05T12:37:43+03:00` | `2026-12-05T12:37:43+03:00` | Добавить проверку UDP OOB на реальном QUIC transport |
| [`e96cdd70e313`](https://github.com/MrFaDeveloper/Xray-core/commit/e96cdd70e313dad702f033eba519a51c15bae3fc) | `2026-12-05T12:37:43+03:00` | `2026-12-05T12:37:43+03:00` | Добавить настраиваемый размер первого пакета Hysteria2 |
| [`377cd6335f9c`](https://github.com/MrFaDeveloper/Xray-core/commit/377cd6335f9c7df8300a17bacdc98bc1e7727548) | `2026-12-05T12:37:43+03:00` | `2026-12-05T12:37:43+03:00` | Объединить очистку XHTTP-сессий с таймаутом рукопожатия |
| [`268bd49a0aff`](https://github.com/MrFaDeveloper/Xray-core/commit/268bd49a0affe6822cb425c63fe08bd611baeefb) | `2026-12-05T12:37:07+03:00` | `2026-12-05T12:37:07+03:00` | Объединить серверные исправления и стенд измерений Xray |
| [`aa2a477b5985`](https://github.com/MrFaDeveloper/Xray-core/commit/aa2a477b5985ff9a64727abd789cc070b7bc7ead) | `2026-12-04T11:27:49+03:00` | `2026-12-04T11:29:24+03:00` | test: cover upload queue close ownership |
| [`2220e3e2ff75`](https://github.com/MrFaDeveloper/Xray-core/commit/2220e3e2ff75517f75157948591d13b9307077f1) | `2026-12-04T11:21:36+03:00` | `2026-12-04T11:29:24+03:00` | splithttp: release rejected packet-up buffers before enqueue |
| [`391403d8c6a2`](https://github.com/MrFaDeveloper/Xray-core/commit/391403d8c6a286261e46d60fdf08f6502a6d3a7f) | `2026-12-04T11:05:23+03:00` | `2026-12-04T11:29:24+03:00` | xhttp: read mixed packet-up bodies into a prefixed buffer |
| [`6cb08b29f205`](https://github.com/MrFaDeveloper/Xray-core/commit/6cb08b29f205509375b558c8e8af2fe60327924f) | `2026-12-04T11:19:51+03:00` | `2026-12-04T11:20:49+03:00` | test: cover timeout reader resume |
| [`22977086e71e`](https://github.com/MrFaDeveloper/Xray-core/commit/22977086e71ecb038f05b3b0237f4acca047cdb6) | `2026-12-04T11:09:49+03:00` | `2026-12-04T11:20:49+03:00` | Stop the read timeout timer when data is ready |
| [`fd9e53085787`](https://github.com/MrFaDeveloper/Xray-core/commit/fd9e53085787cdb771040e9d89bdbdcf8e166524) | `2026-12-04T10:56:17+03:00` | `2026-12-04T11:07:25+03:00` | test: cover filtered UDP OOB forwarding |
| [`9065d4d2d69e`](https://github.com/MrFaDeveloper/Xray-core/commit/9065d4d2d69efe2342a3cce9e08fb711d55cc34f) | `2026-12-04T10:47:51+03:00` | `2026-12-04T11:07:25+03:00` | finalmask: preserve filtered UDP control messages behind an opt-in |
| [`5436ae7acc5c`](https://github.com/MrFaDeveloper/Xray-core/commit/5436ae7acc5cef9a3313c600d9d9575f0ebfc477) | `2026-12-04T11:04:39+03:00` | `2026-12-04T11:07:25+03:00` | test: verify typed upload heap ownership |
| [`d0860a63febf`](https://github.com/MrFaDeveloper/Xray-core/commit/d0860a63febfe8ba6d8131a33c0a2cd599a41cc2) | `2026-12-04T10:50:32+03:00` | `2026-12-04T11:07:25+03:00` | Use a typed heap for reordered XHTTP upload packets |
| [`d58a9ed59cc3`](https://github.com/MrFaDeveloper/Xray-core/commit/d58a9ed59cc391725df5f30a31bae14f78effae3) | `2026-12-03T22:17:38+03:00` | `2026-12-03T22:17:38+03:00` | Combine Hysteria and VLESS transport changes for the first baseline |
| [`7ecd59c7e030`](https://github.com/MrFaDeveloper/Xray-core/commit/7ecd59c7e0303e977b97ee70dadf97a817e653fe) | `2026-12-03T22:17:38+03:00` | `2026-12-03T22:17:38+03:00` | Combine Hysteria and VLESS transport changes for the second baseline |
| [`383ce542af38`](https://github.com/MrFaDeveloper/Xray-core/commit/383ce542af38553a54c00acad457b6044e78fcce) | `2026-12-03T21:40:24+03:00` | `2026-12-03T21:40:24+03:00` | Добавить диагностику удержания owned-batch |
| [`534531097507`](https://github.com/MrFaDeveloper/Xray-core/commit/5345310975074f0e512f8eb43f2e648805786bab) | `2026-12-03T21:16:01+03:00` | `2026-12-03T21:16:01+03:00` | fix: preserve VLESS buffer ownership on dispatch errors |
| [`fbd6a643125a`](https://github.com/MrFaDeveloper/Xray-core/commit/fbd6a643125a0e5be3e73656b05becc069b00e8a) | `2026-12-03T21:14:35+03:00` | `2026-12-03T21:14:35+03:00` | Extend dispatcher early rejection coverage |
| [`77da363b0812`](https://github.com/MrFaDeveloper/Xray-core/commit/77da363b081271bf0c335a49e1c4ce1d38e5df91) | `2026-12-03T21:05:33+03:00` | `2026-12-03T21:05:33+03:00` | fix: mark dispatcher pre-handoff rejections |
| [`0af7b9f4a073`](https://github.com/MrFaDeveloper/Xray-core/commit/0af7b9f4a073a800e7d88db0dc54cf0874ac7bd0) | `2026-12-03T20:45:24+03:00` | `2026-12-03T20:57:10+03:00` | hysteria: owned batch на серверном чтении |
| [`3166fc558663`](https://github.com/MrFaDeveloper/Xray-core/commit/3166fc5586632a82b9e5f63b3cb31cce34e663d5) | `2026-12-03T20:53:33+03:00` | `2026-12-03T20:53:33+03:00` | fix: return pooled VLESS buffer on dispatch rejection |
| [`12ccbf6ccf74`](https://github.com/MrFaDeveloper/Xray-core/commit/12ccbf6ccf746a3171e7567d1b83ab54accac57c) | `2026-12-03T20:45:24+03:00` | `2026-12-03T20:45:24+03:00` | hysteria: owned batch на серверном чтении |
| [`a962b7bac3e7`](https://github.com/MrFaDeveloper/Xray-core/commit/a962b7bac3e7c4e66616cb926bfae5eaf0439994) | `2026-12-03T08:40:02+03:00` | `2026-12-03T08:40:02+03:00` | hysteria: allow smaller initial UDP datagrams on the server |
| [`f73c4fa9f731`](https://github.com/MrFaDeveloper/Xray-core/commit/f73c4fa9f731b380170c48d027c9f1e80ef8108f) | `2026-12-03T08:26:16+03:00` | `2026-12-03T08:34:05+03:00` | hysteria: reuse server UDP receive scratch |
| [`df85096c5994`](https://github.com/MrFaDeveloper/Xray-core/commit/df85096c5994935f583ce4c106418ee7610de598) | `2026-12-03T08:26:16+03:00` | `2026-12-03T08:34:05+03:00` | hysteria: reuse server UDP receive scratch |
| [`7338441056a9`](https://github.com/MrFaDeveloper/Xray-core/commit/7338441056a9237ff692ff046f253f85346a206a) | `2026-12-03T08:28:56+03:00` | `2026-12-03T08:34:05+03:00` | Stop XHTTP upload padding timers when a stream closes |
| [`f658f97c0065`](https://github.com/MrFaDeveloper/Xray-core/commit/f658f97c00655ed2216258cfa497a77792da5336) | `2026-12-03T08:28:56+03:00` | `2026-12-03T08:34:05+03:00` | Stop XHTTP upload padding timers when a stream closes |
| [`eec7ba03f840`](https://github.com/MrFaDeveloper/Xray-core/commit/eec7ba03f840e71559baba494f0a7899df3b7f17) | `2026-12-03T08:28:56+03:00` | `2026-12-03T08:28:56+03:00` | Stop XHTTP upload padding timers when a stream closes |
| [`b0aae82593c2`](https://github.com/MrFaDeveloper/Xray-core/commit/b0aae82593c24d91b7d26664c0742a0e06939d52) | `2026-12-03T08:26:16+03:00` | `2026-12-03T08:26:16+03:00` | hysteria: reuse server UDP receive scratch |
| [`b630a970217a`](https://github.com/MrFaDeveloper/Xray-core/commit/b630a970217a5c86b58c442b355ca42d28183fdf) | `2026-12-03T08:22:05+03:00` | `2026-12-03T08:22:05+03:00` | Убрать повторное копирование пакетного чтения XHTTP |
| [`4663d255f2c2`](https://github.com/MrFaDeveloper/Xray-core/commit/4663d255f2c27274c7dcadd2d833612fc1b03619) | `2026-12-03T07:44:44+03:00` | `2026-12-03T07:51:14+03:00` | Сохранять тело запроса XHTTP при раннем ответе HTTP/1.1 |
| [`744f56e5e45c`](https://github.com/MrFaDeveloper/Xray-core/commit/744f56e5e45c51063c9bc437a162ca1571a43f00) | `2026-12-03T07:39:15+03:00` | `2026-12-03T07:51:14+03:00` | Возвращать первый буфер VLESS при раннем закрытии |
| [`9484a501a71c`](https://github.com/MrFaDeveloper/Xray-core/commit/9484a501a71c000954faa5279078697769e595f1) | `2026-12-02T22:16:03+03:00` | `2026-12-03T07:51:14+03:00` | Брать буфер первого пакета VLESS из пула |
| [`2f985e4abf46`](https://github.com/MrFaDeveloper/Xray-core/commit/2f985e4abf46ec4c05724a8e860fa80eca8e46cf) | `2026-12-03T07:49:16+03:00` | `2026-12-03T07:49:16+03:00` | Build a JSON-only Xray distribution |
| [`368ac0814593`](https://github.com/MrFaDeveloper/Xray-core/commit/368ac08145932012967319472b31f24e6722850d) | `2026-12-03T07:47:12+03:00` | `2026-12-03T07:47:12+03:00` | Preserve server certificate matching and dynamic updates |
| [`06d1c268a3a9`](https://github.com/MrFaDeveloper/Xray-core/commit/06d1c268a3a91c1a4d48cbabb41705c1a1479d7b) | `2026-12-03T07:39:15+03:00` | `2026-12-03T07:47:12+03:00` | Возвращать первый буфер VLESS при раннем закрытии |
| [`8ae7c72d56cf`](https://github.com/MrFaDeveloper/Xray-core/commit/8ae7c72d56cf3bc46a8f155fd58cdf0737d90d0d) | `2026-12-03T07:24:07+03:00` | `2026-12-03T07:47:11+03:00` | Учитывать текущую политику направлений при чтении кеша статистики |
| [`c005f7c3c167`](https://github.com/MrFaDeveloper/Xray-core/commit/c005f7c3c1678b9826d1ef97274d8a318a764fda) | `2026-12-03T07:44:44+03:00` | `2026-12-03T07:47:11+03:00` | Сохранять тело запроса XHTTP при раннем ответе HTTP/1.1 |
| [`4eddae70195d`](https://github.com/MrFaDeveloper/Xray-core/commit/4eddae70195d745c1c7c3048ec1fe12f847d8863) | `2026-12-03T07:44:44+03:00` | `2026-12-03T07:44:44+03:00` | Сохранять тело запроса XHTTP при раннем ответе HTTP/1.1 |
| [`92f7ef50ff45`](https://github.com/MrFaDeveloper/Xray-core/commit/92f7ef50ff4503a0e73465a9d2cb326ea8ea8cce) | `2026-12-03T07:39:15+03:00` | `2026-12-03T07:39:15+03:00` | Возвращать первый буфер VLESS при раннем закрытии |
| [`0371df5a422a`](https://github.com/MrFaDeveloper/Xray-core/commit/0371df5a422afdc0019c18d3773ca2c2ff1fe2bf) | `2026-12-03T07:25:52+03:00` | `2026-12-03T07:35:11+03:00` | Сохранять порядок TLS-сертификатов без сборки временного wildcard-имени |
| [`d60380134316`](https://github.com/MrFaDeveloper/Xray-core/commit/d603801343160c1593985112658eabbcf504f8a8) | `2026-12-03T07:25:52+03:00` | `2026-12-03T07:25:52+03:00` | Сохранять порядок TLS-сертификатов без сборки временного wildcard-имени |
| [`6d22b009d4a5`](https://github.com/MrFaDeveloper/Xray-core/commit/6d22b009d4a53c3dab388bf1d9d3aab4ddc693ca) | `2026-12-03T07:24:07+03:00` | `2026-12-03T07:24:07+03:00` | Учитывать текущую политику направлений при чтении кеша статистики |
| [`e2bf4aff1bea`](https://github.com/MrFaDeveloper/Xray-core/commit/e2bf4aff1beacb46023c1a7b4a726083d3137946) | `2026-12-02T22:37:02+03:00` | `2026-12-03T02:05:38+03:00` | Разбирать данные POST без форматирования имён и повторного чтения кук |
| [`0798be8cbf52`](https://github.com/MrFaDeveloper/Xray-core/commit/0798be8cbf528f058e21190881969731dd1c08ff) | `2026-12-02T22:20:56+03:00` | `2026-12-03T02:04:35+03:00` | Искать сертификат по имени без перебора списка |
| [`c28d0d75c3ba`](https://github.com/MrFaDeveloper/Xray-core/commit/c28d0d75c3ba742b039003f51947e020fed76a6d) | `2026-12-02T22:19:07+03:00` | `2026-12-03T02:03:40+03:00` | Брать счётчики трафика пользователя из кеша |
| [`c86cc85f5f3c`](https://github.com/MrFaDeveloper/Xray-core/commit/c86cc85f5f3c31cfe94dc06b59602b0472cb9680) | `2026-12-03T02:02:33+03:00` | `2026-12-03T02:02:33+03:00` | Support onion services on a dedicated egress |
| [`60db7484e235`](https://github.com/MrFaDeveloper/Xray-core/commit/60db7484e23514ea3a78251298e61c597e3b063a) | `2026-12-02T22:16:03+03:00` | `2026-12-03T02:02:32+03:00` | Брать буфер первого пакета VLESS из пула |
| [`cf1840259368`](https://github.com/MrFaDeveloper/Xray-core/commit/cf1840259368496cdf63e9d97bd9acca29a2bc95) | `2026-12-02T22:37:02+03:00` | `2026-12-02T22:37:02+03:00` | Разбирать данные POST без форматирования имён и повторного чтения кук |
| [`5df13eea4324`](https://github.com/MrFaDeveloper/Xray-core/commit/5df13eea4324924c3db3a0f29c21d781e2403491) | `2026-12-02T22:20:56+03:00` | `2026-12-02T22:20:56+03:00` | Искать сертификат по имени без перебора списка |
| [`4b383005b6ca`](https://github.com/MrFaDeveloper/Xray-core/commit/4b383005b6cac2ce908c6ec61c8cc661a90348ae) | `2026-12-02T22:19:07+03:00` | `2026-12-02T22:19:07+03:00` | Брать счётчики трафика пользователя из кеша |
| [`6b7cbda815ca`](https://github.com/MrFaDeveloper/Xray-core/commit/6b7cbda815cab88df8d471df3387d1e49be154d2) | `2026-12-02T22:16:03+03:00` | `2026-12-02T22:16:03+03:00` | Брать буфер первого пакета VLESS из пула |
| [`26a7d6ef891d`](https://github.com/MrFaDeveloper/Xray-core/commit/26a7d6ef891dc8faa2831f7be611d22d5e35025f) | `2026-12-01T09:44:20+03:00` | `2026-12-01T09:44:20+03:00` | Завершать обе части XHTTP при просроченном рукопожатии |
| [`80944c25023b`](https://github.com/MrFaDeveloper/Xray-core/commit/80944c25023b07e2679bbe9fea2ae48b20feb505) | `2026-12-01T09:40:49+03:00` | `2026-12-01T09:40:49+03:00` | Закрывать XHTTP-потоки с незавершённым рукопожатием VLESS |
| [`93b1fd26b2ea`](https://github.com/MrFaDeveloper/Xray-core/commit/93b1fd26b2ea0492ea07975f19b5023652106178) | `2026-11-30T14:15:38+03:00` | `2026-11-30T14:15:38+03:00` | fix(hysteria): retain established streams during transport idle periods |
| [`6de19215f1f5`](https://github.com/MrFaDeveloper/Xray-core/commit/6de19215f1f50a2f4f7e64cd8aa5f33856312868) | `2026-11-30T14:01:24+03:00` | `2026-11-30T14:01:24+03:00` | fix(hysteria): keep live streams through QUIC idle periods |
| [`69994c0f0ab2`](https://github.com/MrFaDeveloper/Xray-core/commit/69994c0f0ab278f6d51a0ca9a7558ea05f935594) | `2026-11-30T13:00:42+03:00` | `2026-11-30T13:00:42+03:00` | Останавливать таймер XHTTP после открытия потока скачивания |
| [`01aff1364638`](https://github.com/MrFaDeveloper/Xray-core/commit/01aff13646389f3ccc1c337caf9a3abae19d977f) | `2026-11-29T22:29:17+03:00` | `2026-11-29T22:29:17+03:00` | Ограничить число параллельных потоков HTTP/2 на соединение XHTTP |
| [`aaa65a33d31b`](https://github.com/MrFaDeveloper/Xray-core/commit/aaa65a33d31b989576a19b8f7ea5361511011ffe) | `2026-11-29T20:27:34+03:00` | `2026-11-29T20:27:34+03:00` | Сохранить исходный резерв BBR после проверки параллельных соединений |
| [`123177a0286d`](https://github.com/MrFaDeveloper/Xray-core/commit/123177a0286d1d78aa9e8929fc2ec9dae3ff7ad8) | `2026-11-29T19:52:36+03:00` | `2026-11-29T19:52:36+03:00` | Вернуть исходную обработку TLS после проверки хвостовой задержки |
| [`afad3e283a3a`](https://github.com/MrFaDeveloper/Xray-core/commit/afad3e283a3a9b6daa22b532f5e841cc7a2af9dc) | `2026-11-29T18:44:54+03:00` | `2026-11-29T18:44:54+03:00` | Уведомлять клиентов Hysteria2 при штатной остановке сервера |
| [`cb53b945e9e0`](https://github.com/MrFaDeveloper/Xray-core/commit/cb53b945e9e09771ffbeee94b231df36b63462f7) | `2026-11-29T18:25:41+03:00` | `2026-11-29T18:25:41+03:00` | Начинать историю BBR с фактического стартового окна |
| [`eb8f4b99d4c4`](https://github.com/MrFaDeveloper/Xray-core/commit/eb8f4b99d4c4002a6627fe8133ffe03262a166af) | `2026-11-29T17:22:35+03:00` | `2026-11-29T17:22:35+03:00` | Не загружать клиентские корни для серверного TLS без проверки клиента |
| [`29f9e059dd78`](https://github.com/MrFaDeveloper/Xray-core/commit/29f9e059dd78f208aaac0d12d88ba9d9715b058b) | `2026-11-28T17:42:29+03:00` | `2026-11-28T17:42:29+03:00` | Применять серверные правила маршрутизации без перезапуска Xray |
| [`5f1608ec86ab`](https://github.com/MrFaDeveloper/Xray-core/commit/5f1608ec86ab7505348bd4dfff0015a59b4569e9) | `2026-11-28T13:44:03+03:00` | `2026-11-28T13:44:03+03:00` | Освобождать завершённые сессии XHTTP сразу |
| [`4c2bb952ea0c`](https://github.com/MrFaDeveloper/Xray-core/commit/4c2bb952ea0c39c0ce13cfacf2a0f315a0981435) | `2026-11-27T12:49:13+03:00` | `2026-11-27T12:49:13+03:00` | Сравнивать DNS-ответы независимо от порядка |
| [`c23a6bcb31a3`](https://github.com/MrFaDeveloper/Xray-core/commit/c23a6bcb31a3567085a1297921bda57af6069286) | `2026-11-27T12:10:41+03:00` | `2026-11-27T12:10:41+03:00` | Учитывать маршруты активных подключений пользователей |
| [`4ca72b53576b`](https://github.com/MrFaDeveloper/Xray-core/commit/4ca72b53576ba8a77886468588a571c47d4d7194) | `2026-11-26T21:22:53+03:00` | `2026-11-26T21:22:53+03:00` | Учитывать открытые соединения по выходным странам |
| [`eef3f78bcf73`](https://github.com/MrFaDeveloper/Xray-core/commit/eef3f78bcf73b1faea5d7174d578e2f9b65fbf4c) | `2026-11-26T20:25:10+03:00` | `2026-11-26T20:25:10+03:00` | Проверять DNS-over-QUIC на локальном сервере |
| [`2751bcaad9a3`](https://github.com/MrFaDeveloper/Xray-core/commit/2751bcaad9a3e608f85d1c4d1b78bf4d1143019f) | `2026-11-26T20:00:17+03:00` | `2026-11-26T20:00:17+03:00` | Сохранять накопленный трафик выходов после опроса статистики |
| [`764037e7dadd`](https://github.com/MrFaDeveloper/Xray-core/commit/764037e7dadd1732ce23929edb0864a1f888f399) | `2026-11-23T18:39:27+03:00` | `2026-11-23T18:39:27+03:00` | feat: сообщать о блокировке прямого маршрута |
| [`488b45058a3e`](https://github.com/MrFaDeveloper/Xray-core/commit/488b45058a3edcfe5df872bce21fc721fcabfb47) | `2026-11-23T18:01:24+03:00` | `2026-11-23T18:01:24+03:00` | Support fixed-rate traffic outside the paid quota |
| [`d47b07d99f02`](https://github.com/MrFaDeveloper/Xray-core/commit/d47b07d99f028dc433d715f81b6ad3cd07d739d3) | `2026-11-20T01:35:51+03:00` | `2026-11-20T23:23:30+03:00` | Add per-user priority under load |
| [`f8cb7057721a`](https://github.com/MrFaDeveloper/Xray-core/commit/f8cb7057721ae7950ac23d24ff9be3d4a75c1644) | `2026-11-20T01:56:50+03:00` | `2026-11-20T23:22:58+03:00` | Экспериментальная ручка группировки кадров HTTP/2 в одну TLS-запись |
| [`76a04fdf20b3`](https://github.com/MrFaDeveloper/Xray-core/commit/76a04fdf20b32d7a5c65f69c9bc4b82c61147a34) | `2026-11-20T01:56:50+03:00` | `2026-11-20T01:56:50+03:00` | Экспериментальная ручка группировки кадров HTTP/2 в одну TLS-запись |
| [`4f844a004d2e`](https://github.com/MrFaDeveloper/Xray-core/commit/4f844a004d2e8237b346ddf6a8b2445803c60cb4) | `2026-11-20T01:35:51+03:00` | `2026-11-20T01:35:51+03:00` | Add per-user priority under load |
| [`ab7e8a2a6ba3`](https://github.com/MrFaDeveloper/Xray-core/commit/ab7e8a2a6ba36cee245c61826d476f73702517d0) | `2026-11-17T23:47:00+03:00` | `2026-11-17T23:47:00+03:00` | Add opt-in BBR for ordinary HTTP/3 responses |
| [`eb0dc51486b4`](https://github.com/MrFaDeveloper/Xray-core/commit/eb0dc51486b40d2dac90b2af006c69e4673c1f82) | `2026-11-17T16:45:34+03:00` | `2026-11-17T16:45:34+03:00` | test(xhttp): синхронизировать наблюдение таймера и Flush |
| [`61ccfd74fb5f`](https://github.com/MrFaDeveloper/Xray-core/commit/61ccfd74fb5fe6f602b2bfd185594e49e545e05c) | `2026-11-17T16:34:36+03:00` | `2026-11-17T16:34:36+03:00` | Add configurable XHTTP server pacing |
| [`03c05dac969c`](https://github.com/MrFaDeveloper/Xray-core/commit/03c05dac969c77526126e1c939e455d31bb95610) | `2026-11-16T03:48:32+03:00` | `2026-11-16T03:54:39+03:00` | feat: защитить серверный выход правилами маршрутизации |
| [`231117a8d4dc`](https://github.com/MrFaDeveloper/Xray-core/commit/231117a8d4dc54413319fce149e1291f151abb78) | `2026-11-13T19:55:48+03:00` | `2026-11-13T19:57:39+03:00` | Merge current transfer quota handling |
| [`d753e5199c25`](https://github.com/MrFaDeveloper/Xray-core/commit/d753e5199c251335c3bf072254fb5d78b8a75700) | `2026-11-13T19:38:41+03:00` | `2026-11-13T19:38:41+03:00` | revert(xhttp): отложить исправление после финального гейта |
| [`f165918cae43`](https://github.com/MrFaDeveloper/Xray-core/commit/f165918cae433ff167075f80109980b125764a7c) | `2026-11-13T19:22:27+03:00` | `2026-11-13T19:22:27+03:00` | revert(xhttp): отложить прямое чтение после защитного гейта |
| [`fa7970359288`](https://github.com/MrFaDeveloper/Xray-core/commit/fa7970359288e2bf55d5cb26145a343272fb53be) | `2026-11-13T18:56:25+03:00` | `2026-11-13T18:56:25+03:00` | revert(xhttp): исключить непрошедший гейт пул владельцев |
| [`149ffd088d89`](https://github.com/MrFaDeveloper/Xray-core/commit/149ffd088d89b7c62157a361174cddb89bb209b0) | `2026-11-13T18:53:01+03:00` | `2026-11-13T18:53:01+03:00` | Exclude monitoring and connectivity checks from traffic quotas |
| [`d9ef9fb3cb36`](https://github.com/MrFaDeveloper/Xray-core/commit/d9ef9fb3cb36b2874d42d16f5340cd3129e5ea89) | `2026-11-13T13:53:35+03:00` | `2026-11-13T14:14:48+03:00` | Add per-user quotas and rate limits for allowlisted traffic |
| [`1cf2a1f289c2`](https://github.com/MrFaDeveloper/Xray-core/commit/1cf2a1f289c2d893d7d920206b164aa6536ff5ad) | `2026-11-13T13:53:35+03:00` | `2026-11-13T13:53:35+03:00` | feat(wl): учёт и троттл трафика белых списков на пользователя |
| [`14443e3bba81`](https://github.com/MrFaDeveloper/Xray-core/commit/14443e3bba81e04812a902b6d6fdbfb0dfc6151c) | `2026-11-13T13:40:59+03:00` | `2026-11-13T13:40:59+03:00` | perf(xhttp): читать пакет сразу в обычные буферы |
| [`bc73ef5ec6ca`](https://github.com/MrFaDeveloper/Xray-core/commit/bc73ef5ec6ca349581e2866ceb93dc83320cd05d) | `2026-11-13T13:34:48+03:00` | `2026-11-13T13:34:48+03:00` | perf(xhttp): переиспользовать владельца тела запроса |
| [`c71e822dc9df`](https://github.com/MrFaDeveloper/Xray-core/commit/c71e822dc9df4a466f20fe8fa0e98c10e6c70c63) | `2026-11-13T13:25:02+03:00` | `2026-11-13T13:25:02+03:00` | fix(xhttp): освободить тела запросов при отказе и закрытии |
| [`765280158aa5`](https://github.com/MrFaDeveloper/Xray-core/commit/765280158aa5730171743c51ae487aeab148e207) | `2026-11-13T09:56:08+03:00` | `2026-11-13T09:56:08+03:00` | Add transport benchmarking counters to the optional profile endpoint |
| [`a6892f0a837e`](https://github.com/MrFaDeveloper/Xray-core/commit/a6892f0a837eb5dfccb8b61b3327a1e1015bab62) | `2026-11-13T09:23:51+03:00` | `2026-11-13T09:37:11+03:00` | XHTTP и Hysteria: меньшие буферы для обычных ответов |
| [`72fce1b5b712`](https://github.com/MrFaDeveloper/Xray-core/commit/72fce1b5b712ac4020978641c5e09cdd012437ef) | `2026-11-13T09:23:51+03:00` | `2026-11-13T09:23:51+03:00` | XHTTP: чтение упорядоченных пакетов без временных объектов |
| [`405e72eafe07`](https://github.com/MrFaDeveloper/Xray-core/commit/405e72eafe0702fa34475c7785bb19c43dad1d12) | `2026-11-13T01:44:30+03:00` | `2026-11-13T01:44:30+03:00` | Оптимизации XHTTP и Hysteria2 перенесены на v26.11.9 |
| [`7e19087c7357`](https://github.com/MrFaDeveloper/Xray-core/commit/7e19087c7357927a2a687a588ce72b046e2392f6) | `2026-11-13T01:43:27+03:00` | `2026-11-13T01:43:27+03:00` | Update the base to upstream Xray-core v26.11.9 |
| [`d45152ed7684`](https://github.com/MrFaDeveloper/Xray-core/commit/d45152ed768402215b02dab585ffcde8b549d8f6) | `2026-11-13T01:34:56+03:00` | `2026-11-13T01:34:56+03:00` | Add XHTTP and Hysteria transport optimizations to Xray-core |

</details>

<details>
<summary>Отдельная история изменения QUIC — 27 коммитов</summary>

| Коммит | Дата автора | Дата коммита | Изменение |
|---|---|---|---|
| [`6b8d255a12a4`](https://github.com/MrFaDeveloper/Xray-core/commit/6b8d255a12a452b51a084527eb474523644e775c) | `2026-12-04T16:34:59+03:00` | `2026-12-04T16:34:59+03:00` | test: cover send queue receive lease releases |
| [`f63f02fb61e0`](https://github.com/MrFaDeveloper/Xray-core/commit/f63f02fb61e0afe315ebe8f9d3fedbdd13d34d40) | `2026-12-04T16:29:09+03:00` | `2026-12-04T16:29:09+03:00` | quic: release the input buffer after sending Retry |
| [`bc2286af7798`](https://github.com/MrFaDeveloper/Xray-core/commit/bc2286af77986590c59f4f581ce09c1b77f5a67b) | `2026-12-04T16:27:57+03:00` | `2026-12-04T16:27:57+03:00` | quic: release pending response buffers on send queue exit |
| [`ec6dfde7c4cf`](https://github.com/MrFaDeveloper/Xray-core/commit/ec6dfde7c4cfe30f862e3bcae710f3907dd5546e) | `2026-12-04T16:17:10+03:00` | `2026-12-04T16:17:10+03:00` | test: cover server receive queue close drain |
| [`b969054577dc`](https://github.com/MrFaDeveloper/Xray-core/commit/b969054577dc5d53dc603fc630bc4414553b7335) | `2026-12-04T16:10:20+03:00` | `2026-12-04T16:10:20+03:00` | quic: drain received packets when closing the server |
| [`041aa4a3d76d`](https://github.com/MrFaDeveloper/Xray-core/commit/041aa4a3d76df9fcb383dbead6b288bf80c7a278) | `2026-12-04T16:08:07+03:00` | `2026-12-04T16:08:07+03:00` | test: cover QUIC late packet lease |
| [`a25606f5c7cd`](https://github.com/MrFaDeveloper/Xray-core/commit/a25606f5c7cd48ac1ac3519b2c8d51b9ced4d660) | `2026-12-04T16:02:55+03:00` | `2026-12-04T16:02:55+03:00` | quic: close the receive queue before draining on exit |
| [`d92a847943ad`](https://github.com/MrFaDeveloper/Xray-core/commit/d92a847943ad18643bd9444802d0340f9cb1cda4) | `2026-12-04T13:38:40+03:00` | `2026-12-04T13:39:46+03:00` | test: cover server 0-RTT queue ownership cleanup |
| [`d7ac767067e9`](https://github.com/MrFaDeveloper/Xray-core/commit/d7ac767067e939b753b066f093ab93a92a4aaf9c) | `2026-12-04T13:32:48+03:00` | `2026-12-04T13:39:46+03:00` | quic: release discarded server 0-RTT queues |
| [`1c667e2dfd89`](https://github.com/MrFaDeveloper/Xray-core/commit/1c667e2dfd895657ab159199e54cb012894ae287) | `2026-12-04T12:56:23+03:00` | `2026-12-04T12:57:45+03:00` | test(quic): cover deferred packet lease lifecycle |
| [`686f9e88098b`](https://github.com/MrFaDeveloper/Xray-core/commit/686f9e88098bfb16c838e20b7655ce404ccf4721) | `2026-12-04T12:48:09+03:00` | `2026-12-04T12:57:45+03:00` | Release deferred packet buffers when decryption is abandoned |
| [`08235261720f`](https://github.com/MrFaDeveloper/Xray-core/commit/08235261720f12a60687ffb034192f1eddf6d87f) | `2026-12-04T12:30:47+03:00` | `2026-12-04T12:42:33+03:00` | test: cover undecryptable queue lease boundaries |
| [`07c44eb5a12d`](https://github.com/MrFaDeveloper/Xray-core/commit/07c44eb5a12de1f0b2e4a110b3be5fddb4045fcd) | `2026-12-04T12:26:04+03:00` | `2026-12-04T12:42:33+03:00` | quic: release packets rejected by the undecryptable queue |
| [`a810d6ddea49`](https://github.com/MrFaDeveloper/Xray-core/commit/a810d6ddea49ece0a04023caa77b4722c61a0e9c) | `2026-12-04T12:02:13+03:00` | `2026-12-04T12:12:37+03:00` | test: exercise GRO through transport wrapper |
| [`a1139cf83440`](https://github.com/MrFaDeveloper/Xray-core/commit/a1139cf8344013691e93211215ffec30b773ca03) | `2026-12-04T11:47:41+03:00` | `2026-12-04T12:12:37+03:00` | test: log native GRO coalescing in loopback witness |
| [`2ffe2c2ea8a4`](https://github.com/MrFaDeveloper/Xray-core/commit/2ffe2c2ea8a44b1f4019ef8e211c3b3e031e6ad5) | `2026-12-04T11:18:52+03:00` | `2026-12-04T12:12:37+03:00` | test: cover opt-in Linux UDP GRO |
| [`d1da56e4bd30`](https://github.com/MrFaDeveloper/Xray-core/commit/d1da56e4bd3026010045248c24419e1032f7f1a8) | `2026-12-04T10:56:18+03:00` | `2026-12-04T12:12:37+03:00` | quic: handle opt-in Linux UDP GRO receives |
| [`d5767e401e82`](https://github.com/MrFaDeveloper/Xray-core/commit/d5767e401e82ed00e4d33e2ecb921249e325dc26) | `2026-12-04T12:10:13+03:00` | `2026-12-04T12:12:37+03:00` | test: verify QUIC terminal packet buffer ownership |
| [`4ec45ec88163`](https://github.com/MrFaDeveloper/Xray-core/commit/4ec45ec88163fb57d8fae00bff5e825b97b8abc7) | `2026-12-04T12:07:01+03:00` | `2026-12-04T12:12:37+03:00` | quic: release receive buffers on terminal packet paths |
| [`cdafc0fe35b1`](https://github.com/MrFaDeveloper/Xray-core/commit/cdafc0fe35b1ffcbe399ad824e2e944cf6f148f8) | `2026-12-04T12:03:24+03:00` | `2026-12-04T12:03:45+03:00` | test: cover QUIC receive queue rejection ownership |
| [`bbc33b2d688e`](https://github.com/MrFaDeveloper/Xray-core/commit/bbc33b2d688e85685a89a24bd1e48385f9acc720) | `2026-12-04T11:59:20+03:00` | `2026-12-04T12:03:45+03:00` | quic: release receive buffers rejected before enqueue |
| [`f94497099a7b`](https://github.com/MrFaDeveloper/Xray-core/commit/f94497099a7b4590420a8873a5707bf28a2dd488) | `2026-12-04T11:18:52+03:00` | `2026-12-04T12:00:20+03:00` | test: cover adaptive Linux UDP receive batches |
| [`259b25dc26ae`](https://github.com/MrFaDeveloper/Xray-core/commit/259b25dc26aeb8150d5de5f559f6e60303892e5d) | `2026-12-04T11:03:29+03:00` | `2026-12-04T12:00:20+03:00` | quic: adapt Linux UDP receive batch width on opt-in |
| [`663ad0e1bb15`](https://github.com/MrFaDeveloper/Xray-core/commit/663ad0e1bb15d9eeb8c2a492a21e26332e564714) | `2026-12-04T11:42:54+03:00` | `2026-12-04T11:47:35+03:00` | test: verify QUIC send buffer ownership |
| [`180a8720815b`](https://github.com/MrFaDeveloper/Xray-core/commit/180a8720815b4fadcb23fbd88e71d163296ddb13) | `2026-12-04T11:40:13+03:00` | `2026-12-04T11:47:35+03:00` | Release synchronous QUIC send buffers on terminal paths |
| [`fdb3ac20b1a1`](https://github.com/MrFaDeveloper/Xray-core/commit/fdb3ac20b1a197c755acb4fa45193ead458364f1) | `2026-12-04T11:34:35+03:00` | `2026-12-04T11:47:35+03:00` | test: verify QUIC receive buffer ownership |
| [`610f7750bf01`](https://github.com/MrFaDeveloper/Xray-core/commit/610f7750bf0145ab8e3a8913a503161f781254a0) | `2026-12-04T11:11:58+03:00` | `2026-12-04T11:47:35+03:00` | Release receive buffers on terminal transport paths |

</details>
