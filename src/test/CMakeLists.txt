cmake_minimum_required(VERSION 2.8...3.30)

project(vitastor)

### Test stubs

# stub_osd, stub_bench
add_executable(stub_osd stub_osd.cpp)
target_link_libraries(stub_osd util)
add_executable(stub_bench stub_bench.cpp)
target_link_libraries(stub_bench util)

# bindiff
add_executable(bindiff
	bindiff.c
)

# stub_uring_osd
add_executable(stub_uring_osd
	EXCLUDE_FROM_ALL
	stub_uring_osd.cpp
)
target_link_libraries(stub_uring_osd
	vitastor_net
	${LIBURING_LIBRARIES}
	${IBVERBS_LIBRARIES}
	${RDMACM_LIBRARIES}
)

# test_msgr_stop
add_executable(test_msgr_stop
	EXCLUDE_FROM_ALL
	test_msgr_stop.cpp
)
target_link_libraries(test_msgr_stop
	vitastor_net
	${LIBURING_LIBRARIES}
	${IBVERBS_LIBRARIES}
	${RDMACM_LIBRARIES}
)
add_dependencies(build_tests test_msgr_stop)
add_test(NAME test_msgr_stop COMMAND test_msgr_stop)
set_tests_properties(test_msgr_stop PROPERTIES SKIP_RETURN_CODE 77)

# test_msgr_peer_config
add_executable(test_msgr_peer_config
	EXCLUDE_FROM_ALL
	test_msgr_peer_config.cpp
)
target_link_libraries(test_msgr_peer_config
	vitastor_net
	${LIBURING_LIBRARIES}
	${IBVERBS_LIBRARIES}
	${RDMACM_LIBRARIES}
)
add_dependencies(build_tests test_msgr_peer_config)
add_test(NAME test_msgr_peer_config COMMAND test_msgr_peer_config)

# test_http_client
add_executable(test_http_client
	EXCLUDE_FROM_ALL
	test_http_client.cpp
)
target_link_libraries(test_http_client
	vitastor_net
	${LIBURING_LIBRARIES}
	${IBVERBS_LIBRARIES}
	${RDMACM_LIBRARIES}
)
add_dependencies(build_tests test_http_client)
add_test(NAME test_http_client COMMAND test_http_client)

# test_allocator
add_executable(test_allocator EXCLUDE_FROM_ALL test_allocator.cpp)
target_link_libraries(test_allocator util)
add_dependencies(build_tests test_allocator)
add_test(NAME test_allocator COMMAND test_allocator)

# test_ringloop
add_executable(test_ringloop EXCLUDE_FROM_ALL test_ringloop.cpp)
target_link_libraries(test_ringloop util)
add_dependencies(build_tests test_ringloop)
add_test(NAME test_ringloop COMMAND test_ringloop)
set_tests_properties(test_ringloop PROPERTIES SKIP_RETURN_CODE 77)

# test_heap
add_executable(test_heap
	EXCLUDE_FROM_ALL
	test_heap.cpp
	../blockstore/multilist.cpp
	../blockstore/blockstore_heap.cpp
	../blockstore/blockstore_disk.cpp
)
target_link_libraries(test_heap
	util
	crc32c
)
add_dependencies(build_tests test_heap)
add_test(NAME test_heap COMMAND test_heap)
target_compile_options(test_heap PRIVATE -coverage)
target_link_options(test_heap PRIVATE -coverage)

# test_cas
add_executable(test_cas
	test_cas.cpp
)
target_link_libraries(test_cas
	vitastor_client
)

# test_crc32
add_executable(test_crc32
	test_crc32.cpp
)

# test_blockstore
add_executable(test_blockstore EXCLUDE_FROM_ALL test_blockstore.cpp ringloop_mock.cpp)
add_dependencies(build_tests test_blockstore)
target_link_libraries(test_blockstore vitastor_blk vitastor_common)
add_test(NAME test_blockstore COMMAND test_blockstore)

# test_blockstore_v1
add_executable(test_blockstore_v1 EXCLUDE_FROM_ALL test_blockstore_v1.cpp ringloop_mock.cpp)
add_dependencies(build_tests test_blockstore_v1)
target_link_libraries(test_blockstore_v1 vitastor_blk vitastor_common)
add_test(NAME test_blockstore_v1 COMMAND test_blockstore_v1)

# test_blockstore_chaos
add_executable(test_blockstore_chaos EXCLUDE_FROM_ALL test_blockstore_chaos.cpp ringloop_mock.cpp)
add_dependencies(build_tests test_blockstore_chaos)
target_link_libraries(test_blockstore_chaos vitastor_blk vitastor_common)
add_test(NAME test_blockstore_chaos COMMAND test_blockstore_chaos)

# test_peering_tombstone
add_executable(test_peering_tombstone
	EXCLUDE_FROM_ALL
	test_peering_tombstone.cpp
	../osd/osd_peering_pg.cpp
)
target_link_libraries(test_peering_tombstone util)
add_dependencies(build_tests test_peering_tombstone)
add_test(NAME test_peering_tombstone COMMAND test_peering_tombstone)

# test_atomic
add_executable(test_atomic test_atomic.cpp)
target_link_libraries(test_atomic util)

# test_str_util
add_executable(test_str_util EXCLUDE_FROM_ALL test_str_util.cpp)
target_link_libraries(test_str_util util)
add_dependencies(build_tests test_str_util)
add_test(NAME test_str_util COMMAND test_str_util)

# test_msgr_kdf
add_executable(test_msgr_kdf EXCLUDE_FROM_ALL test_msgr_kdf.cpp)
target_link_libraries(test_msgr_kdf vitastor_common)
add_dependencies(build_tests test_msgr_kdf)
add_test(NAME test_msgr_kdf COMMAND test_msgr_kdf)

# test_xdr
add_executable(test_xdr
	EXCLUDE_FROM_ALL
	test_xdr.cpp
	../nfs/proto/xdr_impl.cpp
)
add_dependencies(build_tests test_xdr)
add_test(NAME test_xdr COMMAND test_xdr)
