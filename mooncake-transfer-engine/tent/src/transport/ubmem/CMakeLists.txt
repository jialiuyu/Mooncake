if(USE_UBMEM)
  file(GLOB UBMEM_SOURCES "*.cpp")
  if(UBMEM_SOURCES)
    add_library(tent_xport_ubmem STATIC ${UBMEM_SOURCES})
    target_link_libraries(tent_xport_ubmem PUBLIC tent_common ${CMAKE_DL_LIBS})
    # remote_cache/ubmem_transport include the control plane, which pulls in
    # ylt/coro_rpc headers; link YLT explicitly so a standalone build of this
    # target does not depend on globally injected include directories.
    if(TARGET yalantinglibs::yalantinglibs)
      target_link_libraries(tent_xport_ubmem
                            PUBLIC yalantinglibs::yalantinglibs)
    endif()
    if(OBMM_INCLUDE_DIR)
      target_include_directories(tent_xport_ubmem PRIVATE ${OBMM_INCLUDE_DIR})
      target_compile_definitions(tent_xport_ubmem
                                 PRIVATE TENT_HAS_OBMM_HEADERS=1)
    endif()
    if(USE_UBMEM_MOCK)
      target_sources(
        tent_xport_ubmem
        PRIVATE
          ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ubmem_mock/loopback_obmm_adapter.cpp
      )
      target_include_directories(
        tent_xport_ubmem
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ubmem_mock)
      target_compile_definitions(tent_xport_ubmem
                                 PRIVATE TENT_UBMEM_MOCK_ADAPTER=1)
      target_link_libraries(tent_xport_ubmem PUBLIC rt)
    endif()
  endif()
endif()
