// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/memory.hpp>
#include <rinfabric/copy_graph.hpp>
#include <rinfabric/peer_transfer.hpp>
#include <functional>
#include <algorithm>
#include <memory>
#include <rinfabric/device_rpc.hpp>
namespace rinfabric {
inline constexpr std::uint32_t feature_memory=2u, feature_sync=4u, feature_kernel=8u, feature_binary_module=16u, feature_small_scalar=32u, feature_param_info=64u, feature_memory_info=128u, feature_context_reset=256u, feature_uuid_open=1024u, feature_legacy_stream=2048u, feature_thread_streams=4096u, feature_sync_query=8192u, feature_async_d2d=16384u, feature_async_h2d=32768u, feature_async_d2h=65536u, feature_dependency_retire=131072u, feature_transfer_credits=262144u, feature_staging_reserve=524288u, feature_staging_control=1048576u, feature_transfer_receipts=2097152u, feature_transfer_query_batch=4194304u, feature_submission_batch=8388608u, feature_submission_batch_v2=16777216u, feature_submission_batch_staging=33554432u, feature_download_collect_batch=67108864u, feature_staging_wave=134217728u, feature_query_pipeline=268435456u, feature_read_pipeline=536870912u, feature_write_pipeline=1073741824u;
enum class MemoryOp:std::uint32_t { context_reset=30, memory_info=31, open=32, allocate=33, free=34, upload=35, download=36, copy=37, close=38, stream_create=40, stream_destroy=41, stream_sync=42, event_create=43, event_destroy=44, event_record=45, event_sync=46, stream_wait_event=47, context_sync=48, module_load=49, module_unload=50, function_get=51, function_release=52, kernel_launch=53, module_image_load=54, function_param_info=55, stream_query=56, event_query=57, copy_async=58, upload_async=59, download_async=60, download_collect=61, transfer_credits=62, staging_reserve=63, staging_cancel=64, transfer_query=65, transfer_query_batch=66, submission_batch=67, submission_batch_v2=68, download_collect_batch=69, upload_window=70, copy_window=71, command_window=72, bulk_window=73, read_response_window=74, read_stream_window=75, submission_stream=76, collection_stream=77, copy_graph=78, submission_graph=79, reduce_f32_prepare=80, reduce_f32_add=81, peer_prepare=82, peer_receive=83, peer_send=84, peer_cancel=85, peer_directory=86, peer_prepare_from=87, peer_send_to=88, peer_prepare_reuse=89, peer_send_reuse=90, peer_stats=91, peer_link_samples=92, gpu_location=93, gpu_topology=94, nvlink_topology=95, peer_locality=96, peer_channel_probe=97, peer_channel_reset=98, peer_ipc_stats=99, peer_route_stats=100, peer_route_stats_v2=101, reduce_f32_async=102, peer_start=103, peer_completion=104, peer_start_ordered=105, peer_side_work=106, collective_copy=107, collective_add_f32=108, collective_upload=109, collective_download=110, collective_upload_window=111, collective_acquire=112, collective_release=113, narrow_reduce_prepare=114,narrow_reduce_apply=115,reduce_f64_prepare=116,reduce_f64_add=117,extrema_prepare=118,extrema_apply=119,arithmetic_prepare=120,arithmetic_apply=121,integer_reduce_prepare=122,integer_reduce_apply=123,integer_average_prepare=124,integer_average_apply=125 };
// Fixed-width v1 submission batch: opcode + six u64 words, big endian.
inline constexpr std::size_t submission_batch_limit=16,submission_command_bytes=52,submission_result_bytes=12;
inline constexpr std::uint32_t submission_skipped=0xffffffffu;
inline constexpr auto download_collect_batch_features=feature_download_collect_batch|feature_sync|feature_sync_query|feature_async_d2d|feature_async_d2h;
inline constexpr std::size_t download_collect_batch_limit=8;
struct DownloadRequest {std::uint64_t id=0,bytes=0;};
// Includes outer status and per-record status. Zero means invalid.
inline std::size_t download_collect_reply_size(std::span<const DownloadRequest> requests,std::size_t frame)noexcept{
  if(requests.empty()||requests.size()>download_collect_batch_limit||frame<4||requests.size()*16>frame)return 0;
  std::size_t size=4;
  for(std::size_t i=0;i<requests.size();++i){
    auto r=requests[i];
    if(!r.id||!r.bytes||r.bytes>1024*1024||frame-size<4||r.bytes>frame-size-4)return 0;
    for(std::size_t j=0;j<i;++j)if(requests[j].id==r.id)return 0;
    size+=4+static_cast<std::size_t>(r.bytes);
  }
  return size;
}
inline constexpr auto query_pipeline_features=feature_query_pipeline|feature_sync|feature_sync_query|feature_async_d2d|feature_transfer_receipts;
inline constexpr std::size_t query_pipeline_window=8;
inline constexpr std::size_t read_pipeline_chunk=1024*1024,read_pipeline_payload_budget=query_pipeline_window*read_pipeline_chunk;
inline constexpr std::size_t upload_window_header=32,upload_window_limit=8;
inline constexpr std::size_t upload_window_chunk(std::size_t frame)noexcept{return frame>upload_window_header?std::min(frame-upload_window_header,read_pipeline_chunk):0;}
inline constexpr auto submission_batch_features=feature_submission_batch|feature_sync|feature_sync_query|feature_async_d2d|feature_transfer_receipts|feature_dependency_retire;
// Extension word zero, bit zero. The legacy marker alone grants no operation.
inline constexpr std::size_t extension_copy_window=0,copy_window_limit=8,copy_window_request_bytes=56,copy_window_reply_bytes=16;
inline constexpr std::size_t extension_command_window=1,command_window_header=12,extension_read_scheduler=2,extension_bulk_window=3,extension_read_response_window=4,extension_read_stream_window=5,extension_submission_stream=6,extension_collection_stream=7,extension_copy_graph=8,extension_submission_graph=9,extension_reduce_f32=10,extension_peer_transfer=11,extension_peer_directory=12,extension_peer_reuse=13,extension_peer_link_samples=14,extension_gpu_location=15,extension_gpu_topology=16,extension_nvlink_topology=17,extension_peer_locality=18,extension_peer_recovery=19,extension_peer_ipc_stats=20,extension_peer_ipc_consent=21,extension_peer_rdma=22,extension_peer_rdma_reuse=23,extension_peer_route_stats=24,extension_peer_gdr=25,extension_peer_gdr_reuse=26,extension_peer_gdr_aead=27,extension_peer_route_stats_v2=28,extension_reduce_f32_async=29,extension_peer_rdma_fragments=30,extension_peer_completion=31,extension_peer_ordered=32,extension_peer_side_work=33,extension_peer_send_side_work=34,extension_collective_scoped=35,extension_collective_host=36,extension_collective_host_window=37,extension_collective_scratch=38,extension_narrow_reduce=39,extension_fp8_reduce=40,extension_reduce_f64=41,extension_extrema=42,extension_narrow_extrema=43,extension_arithmetic=44,extension_narrow_arithmetic=45,extension_integer_reduce=46,extension_integer_average=47,extension_integer_average_partial=48;
inline constexpr CapabilityExtensions memory_extensions(bool stream_worker=false,bool peer_transfer=false,bool peer_directory=true,bool peer_reuse=true) noexcept{
  CapabilityExtensions e{};e.set(extension_copy_window);e.set(extension_command_window);e.set(extension_read_scheduler);e.set(extension_bulk_window);e.set(extension_read_response_window);e.set(extension_copy_graph);e.set(extension_submission_graph);e.set(extension_reduce_f32);e.set(extension_reduce_f32_async);e.set(extension_collective_scoped);e.set(extension_collective_host);e.set(extension_collective_host_window);e.set(extension_collective_scratch);e.set(extension_narrow_reduce);e.set(extension_fp8_reduce);e.set(extension_reduce_f64);e.set(extension_extrema);e.set(extension_narrow_extrema);e.set(extension_arithmetic);e.set(extension_narrow_arithmetic);e.set(extension_integer_reduce);e.set(extension_integer_average);e.set(extension_integer_average_partial);e.set(extension_gpu_location);e.set(extension_gpu_topology);e.set(extension_nvlink_topology);if(peer_transfer){e.set(extension_peer_transfer);if(peer_directory){e.set(extension_peer_directory);if(peer_reuse){e.set(extension_peer_reuse);e.set(extension_peer_recovery);}e.set(extension_peer_link_samples);e.set(extension_peer_locality);e.set(extension_peer_ipc_stats);e.set(extension_peer_ipc_consent);e.set(extension_peer_rdma);e.set(extension_peer_rdma_fragments);e.set(extension_peer_gdr);e.set(extension_peer_gdr_aead);e.set(extension_peer_route_stats);e.set(extension_peer_route_stats_v2);if(peer_reuse){e.set(extension_peer_rdma_reuse);e.set(extension_peer_gdr_reuse);}}}if(stream_worker){e.set(extension_read_stream_window);e.set(extension_submission_stream);e.set(extension_collection_stream);if(peer_transfer){e.set(extension_peer_completion);e.set(extension_peer_ordered);e.set(extension_peer_side_work);e.set(extension_peer_send_side_work);}}return e;
}
inline constexpr bool copy_window_enabled(const Capabilities& c) noexcept{
  return (c.features&(feature_capability_extensions|feature_memory|submission_batch_features))==
    (feature_capability_extensions|feature_memory|submission_batch_features)&&c.extensions.has(extension_copy_window);
}
inline constexpr bool command_window_enabled(const Capabilities& c) noexcept{
  return copy_window_enabled(c)&&c.extensions.has(extension_command_window);
}
// Reserve complete application-frame bytes until ordered publication.
inline constexpr std::size_t read_scheduler_request_budget=512;
inline constexpr std::size_t read_scheduler_reply_budget=2*(header_size+4+read_pipeline_chunk);
inline constexpr bool read_scheduler_enabled(const Capabilities& c) noexcept{
  return (c.features&(feature_memory|feature_capability_extensions))==(feature_memory|feature_capability_extensions)&&
    c.extensions.has(extension_read_scheduler);
}
// Explicit read-only response group; the envelope reserves logical IDs
// [first,first+count) and never interleaves with mutating windows.
inline constexpr std::size_t read_response_window_header=8;
inline constexpr bool read_response_window_enabled(const Capabilities& c) noexcept{
  return read_scheduler_enabled(c)&&c.extensions.has(extension_read_response_window);
}
inline constexpr bool read_stream_window_enabled(const Capabilities& c) noexcept{
  return read_response_window_enabled(c)&&c.extensions.has(extension_read_stream_window);
}
inline constexpr bool submission_stream_enabled(const Capabilities& c) noexcept{
  return read_stream_window_enabled(c)&&c.extensions.has(extension_submission_stream)&&
    (c.features&(submission_batch_features|feature_submission_batch_v2))==(submission_batch_features|feature_submission_batch_v2);
}
inline constexpr std::size_t collection_stream_threshold=64*1024;
inline constexpr bool collection_stream_enabled(const Capabilities& c) noexcept{
  return read_stream_window_enabled(c)&&c.extensions.has(extension_collection_stream)&&
    (c.features&download_collect_batch_features)==download_collect_batch_features;
}
inline constexpr bool copy_graph_enabled(const Capabilities& c) noexcept{
  return (c.features&(feature_capability_extensions|feature_memory|submission_batch_features))==
    (feature_capability_extensions|feature_memory|submission_batch_features)&&c.extensions.has(extension_copy_graph);
}
inline constexpr bool submission_graph_enabled(const Capabilities& c) noexcept{
  return copy_graph_enabled(c)&&c.extensions.has(extension_submission_graph)&&
    (c.features&feature_submission_batch_v2);
}
inline constexpr bool reduce_f32_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_memory|feature_sync|feature_capability_extensions;
  return (c.features&required)==required&&c.extensions.has(extension_reduce_f32);
}
inline constexpr bool reduce_f32_async_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_dependency_retire|feature_transfer_receipts|feature_sync_query|feature_async_d2d;
  return reduce_f32_enabled(c)&&(c.features&required)==required&&c.frame_limit>=48&&c.extensions.has(extension_reduce_f32_async);
}
inline constexpr bool peer_transfer_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_memory|feature_sync|feature_capability_extensions;
  return (c.features&required)==required&&c.extensions.has(extension_peer_transfer)&&c.frame_limit>=58;
}
inline constexpr bool peer_completion_enabled(const Capabilities& c)noexcept{
  return peer_transfer_enabled(c)&&read_stream_window_enabled(c)&&c.frame_limit>=70&&c.extensions.has(extension_peer_completion);
}
inline constexpr bool peer_ordered_enabled(const Capabilities& c)noexcept{
  return peer_completion_enabled(c)&&c.frame_limit>=86&&(c.features&feature_dependency_retire)&&c.extensions.has(extension_peer_ordered);
}
inline constexpr bool peer_side_work_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_async_d2d|feature_sync_query|feature_transfer_receipts;
  return peer_ordered_enabled(c)&&(c.features&required)==required&&c.extensions.has(extension_peer_side_work);
}
inline constexpr bool collective_scoped_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_capability_extensions|feature_memory|feature_sync|feature_dependency_retire;
  return (c.features&required)==required&&c.frame_limit>=40&&c.extensions.has(extension_collective_scoped);
}
inline constexpr bool narrow_reduce_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.frame_limit>=48&&c.extensions.has(extension_narrow_reduce);
}
inline constexpr bool fp8_reduce_enabled(const Capabilities& c)noexcept{
  return narrow_reduce_enabled(c)&&c.extensions.has(extension_fp8_reduce);
}
inline constexpr bool reduce_f64_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.extensions.has(extension_reduce_f64);
}
inline constexpr bool narrow_extrema_enabled(const Capabilities& c)noexcept{
  return narrow_reduce_enabled(c)&&c.extensions.has(extension_narrow_extrema);
}
inline constexpr bool integer_reduce_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.frame_limit>=48&&c.extensions.has(extension_integer_reduce);
}
inline constexpr bool integer_average_enabled(const Capabilities& c)noexcept{
  return integer_reduce_enabled(c)&&c.frame_limit>=56&&c.extensions.has(extension_integer_average);
}
inline constexpr bool integer_average_partial_enabled(const Capabilities& c)noexcept{
  return integer_average_enabled(c)&&c.extensions.has(extension_integer_average_partial);
}
inline constexpr bool arithmetic_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.frame_limit>=56&&c.extensions.has(extension_arithmetic);
}
inline constexpr bool narrow_arithmetic_enabled(const Capabilities& c)noexcept{
  return narrow_reduce_enabled(c)&&arithmetic_enabled(c)&&c.extensions.has(extension_narrow_arithmetic);
}
inline constexpr bool extrema_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.frame_limit>=48&&c.extensions.has(extension_extrema);
}
inline constexpr bool collective_host_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.extensions.has(extension_collective_host);
}
inline constexpr bool collective_host_window_enabled(const Capabilities& c)noexcept{
  return collective_host_enabled(c)&&c.extensions.has(extension_collective_host_window);
}
inline constexpr bool collective_scratch_enabled(const Capabilities& c)noexcept{
  return collective_scoped_enabled(c)&&c.extensions.has(extension_collective_scratch);
}
inline constexpr bool peer_send_side_work_enabled(const Capabilities& c)noexcept{
  return peer_side_work_enabled(c)&&c.extensions.has(extension_peer_send_side_work);
}
inline constexpr bool peer_directory_enabled(const Capabilities& c)noexcept{return peer_transfer_enabled(c)&&c.frame_limit>=66&&c.extensions.has(extension_peer_directory);}
inline constexpr bool peer_reuse_enabled(const Capabilities& c)noexcept{return peer_directory_enabled(c)&&c.extensions.has(extension_peer_reuse);}
inline constexpr bool peer_link_samples_enabled(const Capabilities& c)noexcept{
  return peer_directory_enabled(c)&&c.frame_limit>=4+peer_link_table_bytes&&c.extensions.has(extension_peer_link_samples);
}
inline constexpr bool peer_route_stats_enabled(const Capabilities& c)noexcept{
  return peer_directory_enabled(c)&&c.frame_limit>=4+peer_route_stats_bytes&&c.extensions.has(extension_peer_route_stats);
}
inline constexpr bool peer_route_stats_v2_enabled(const Capabilities& c)noexcept{
  return peer_route_stats_enabled(c)&&c.frame_limit>=4+peer_route_stats_v2_bytes&&c.extensions.has(extension_peer_route_stats_v2);
}
inline constexpr bool gpu_location_enabled(const Capabilities& c)noexcept{
  constexpr auto required=feature_memory|feature_sync|feature_capability_extensions;
  return (c.features&required)==required&&c.frame_limit>=52&&c.extensions.has(extension_gpu_location);
}
inline constexpr bool gpu_topology_enabled(const Capabilities& c)noexcept{return gpu_location_enabled(c)&&c.extensions.has(extension_gpu_topology);}
inline constexpr bool nvlink_topology_enabled(const Capabilities& c)noexcept{return gpu_location_enabled(c)&&c.extensions.has(extension_nvlink_topology);}
// Internal response piece (not a wire opcode). A streamed frame starts
// with a header and outer status, then fixed-width body-only records.
enum class ResponsePiece {frame,begin,body,collection_begin,collection_body};
// Bulk windows reserve complete application-frame bytes in each direction.
inline constexpr std::size_t bulk_window_limit=8,bulk_window_header=36,bulk_window_reply_header=8;
inline constexpr std::size_t bulk_window_budget=2*1024*1024+4096;
inline constexpr bool bulk_window_enabled(const Capabilities& c) noexcept{
  return (c.features&(feature_memory|feature_capability_extensions))==(feature_memory|feature_capability_extensions)&&
    c.extensions.has(extension_bulk_window);
}
struct BulkTransfer {
  std::uint64_t handle=0,offset=0;
  std::span<const std::uint8_t> upload{};
  std::span<std::uint8_t> download{};
  // Exactly one span must be nonempty. Output is not published until the
  // complete response window validates. The caller owns both spans.
};
struct BulkResult {
  bool attempted=false;
  MemoryStatus status=MemoryStatus::driver_error;
};
inline constexpr auto submission_staging_features=submission_batch_features|feature_submission_batch_v2|feature_submission_batch_staging|feature_transfer_credits|feature_staging_reserve|feature_staging_control;
struct SubmissionCommand {
  MemoryOp op{};
  std::array<std::uint64_t,6> words{};
  LaunchShape shape{};
  std::array<KernelArg,max_kernel_args> args{};
  std::size_t arg_count=0;
  // Immutable owned payload; alias the existing caller snapshot without copying.
  std::shared_ptr<const std::vector<std::uint8_t>> upload_data;
  std::size_t upload_begin=0,upload_size=0;
  std::span<const std::uint8_t> upload_payload()const noexcept{
    if(!upload_data||upload_begin>upload_data->size()||upload_size>upload_data->size()-upload_begin)return {};
    return std::span<const std::uint8_t>(*upload_data).subspan(upload_begin,upload_size);
  }
  static SubmissionCommand copy(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,std::uint64_t stream){
    return {MemoryOp::copy_async,{dst,doff,src,soff,bytes,stream}};
  }
  static SubmissionCommand record(std::uint64_t event,std::uint64_t stream){return {MemoryOp::event_record,{event,stream}};}
  static SubmissionCommand wait(std::uint64_t stream,std::uint64_t event){return {MemoryOp::stream_wait_event,{stream,event}};}
  static std::optional<SubmissionCommand> kernel(std::uint64_t fn,std::uint64_t stream,LaunchShape shape,std::span<const KernelArg> args){
    if(args.size()>max_kernel_args)return {};
    SubmissionCommand c{MemoryOp::kernel_launch,{fn,stream}};
    c.shape=shape;c.arg_count=args.size();
    std::copy(args.begin(),args.end(),c.args.begin());return c;
  }
  static SubmissionCommand upload(std::uint64_t dst,std::uint64_t offset,std::uint64_t stream,std::shared_ptr<const std::vector<std::uint8_t>> data){
    const auto size=data?data->size():0;
    return upload_slice(dst,offset,stream,std::move(data),0,size);
  }
  static SubmissionCommand upload_slice(std::uint64_t dst,std::uint64_t offset,std::uint64_t stream,std::shared_ptr<const std::vector<std::uint8_t>> data,std::size_t begin,std::size_t size){
    SubmissionCommand c{MemoryOp::upload_async,{dst,offset,stream}};c.upload_data=std::move(data);c.upload_begin=begin;c.upload_size=size;return c;
  }
  static SubmissionCommand download(std::uint64_t src,std::uint64_t offset,std::uint64_t bytes,std::uint64_t stream){
    return {MemoryOp::download_async,{src,offset,bytes,stream}};
  }
  bool staged()const noexcept{return op==MemoryOp::upload_async||op==MemoryOp::download_async;}
  bool download_id()const noexcept{return op==MemoryOp::download_async;}
  std::size_t wire_bytes(bool v2)const noexcept{
    if(v2&&op==MemoryOp::upload_async)return 32+upload_payload().size();
    if(v2&&op==MemoryOp::download_async)return 40;
    return v2?56+(op==MemoryOp::kernel_launch?20*arg_count:0):submission_command_bytes;
  }
  bool valid(std::uint32_t features)const noexcept{
    auto stream_ok=[&](auto stream){return stream||(features&feature_legacy_stream);};
    if(staged()){
      const auto feature=op==MemoryOp::upload_async?feature_async_h2d:feature_async_d2h;
      if((features&(submission_staging_features|feature))!=(submission_staging_features|feature)||arg_count||!words[0])return false;
      if(op==MemoryOp::upload_async)return !upload_payload().empty()&&upload_payload().size()<=1024*1024&&
        stream_ok(words[2])&&!words[3]&&!words[4]&&!words[5];
      return !upload_data&&!upload_begin&&!upload_size&&words[2]&&words[2]<=1024*1024&&stream_ok(words[3])&&!words[4]&&!words[5];
    }
    if(upload_data||upload_begin||upload_size)return false;
    if(op==MemoryOp::kernel_launch){
      if((features&(feature_submission_batch_v2|feature_kernel|feature_sync))!=(feature_submission_batch_v2|feature_kernel|feature_sync)||
         !words[0]||!stream_ok(words[1])||arg_count>args.size()||shape.shared_bytes>98304)return false;
      for(std::size_t i=2;i<words.size();++i)if(words[i])return false;
      std::uint64_t threads=1;
      for(unsigned i=0;i<3;++i){
        if(!shape.grid[i]||!shape.block[i]||shape.block[i]>1024||threads>1024/shape.block[i])return false;
        threads*=shape.block[i];
      }
      for(auto a:std::span(args).first(arg_count)){
        switch(a.kind){
          case ArgKind::buffer:if(!a.value)return false;break;
          case ArgKind::u8:if(!(features&feature_small_scalar)||a.offset||a.value>0xffu)return false;break;
          case ArgKind::u16:if(!(features&feature_small_scalar)||a.offset||a.value>0xffffu)return false;break;
          case ArgKind::u32:if(a.offset||a.value>0xffffffffu)return false;break;
          case ArgKind::u64:if(a.offset)return false;break;
          default:return false;
        }
      }
      return true;
    }
    if(arg_count)return false;
    if(op==MemoryOp::copy_async)return words[0]&&words[2]&&stream_ok(words[5]);
    if(op!=MemoryOp::event_record&&op!=MemoryOp::stream_wait_event)return false;
    for(std::size_t i=2;i<words.size();++i)if(words[i])return false;
    return op==MemoryOp::event_record?words[0]&&stream_ok(words[1]):words[1]&&stream_ok(words[0]);
  }
  bool needs_receipt()const noexcept{
    return staged()||(op==MemoryOp::copy_async&&words[4]&&(words[0]!=words[2]||words[1]!=words[3]));
  }
};
// Explicit mixed DAG. Kernels have unknown effects (including globals),
// so they are full in-graph barriers until an audited effects ABI exists.
inline std::uint64_t graph_stream(const SubmissionCommand& c)noexcept{
  switch(c.op){
    case MemoryOp::copy_async:return c.words[5];
    case MemoryOp::upload_async:return c.words[2];
    case MemoryOp::download_async:return c.words[3];
    case MemoryOp::kernel_launch:return c.words[1];
    default:return 0;
  }
}
struct GraphRange {std::uint64_t handle=0,offset=0,bytes=0;bool write=false;};
struct SubmissionGraphPlan {
  CopyGraphPlan schedule{};
  std::size_t uploads=0,downloads=0;
};
inline std::optional<SubmissionGraphPlan> plan_submission_graph(std::span<const SubmissionCommand> commands,
    std::span<const std::uint32_t> after,std::uint32_t features)noexcept{
  if(commands.empty()||commands.size()>copy_graph_limit||commands.size()!=after.size())return {};
  SubmissionGraphPlan result{};
  auto& plan=result.schedule;
  std::array<std::array<GraphRange,2>,copy_graph_limit> ranges{};
  std::array<std::size_t,copy_graph_limit> counts{},weight{};
  for(std::size_t i=0;i<commands.size();++i){
    const auto& c=commands[i];const auto& w=c.words;const auto stream=graph_stream(c);
    if(!stream||!c.valid(features)||(after[i]&~((std::uint32_t{1}<<i)-1)))return {};
    switch(c.op){
      case MemoryOp::copy_async:
        if(copy_graph_overlap(w[0],w[1],w[4],w[2],w[3],w[4]))return {};
        ranges[i]={GraphRange{w[0],w[1],w[4],true},GraphRange{w[2],w[3],w[4],false}};counts[i]=2;break;
      case MemoryOp::upload_async:
        if(++result.uploads>8||!(features&feature_staging_wave))return {};
        ranges[i][0]={w[0],w[1],c.upload_payload().size(),true};counts[i]=1;break;
      case MemoryOp::download_async:
        if(++result.downloads>8||!(features&feature_staging_wave))return {};
        ranges[i][0]={w[0],w[1],w[2],false};counts[i]=1;break;
      case MemoryOp::kernel_launch:break;
      default:return {};
    }
    for(std::size_t j=0;j<counts[i];++j){
      const auto& r=ranges[i][j];
      if(!r.handle||!r.bytes||r.bytes>std::numeric_limits<std::size_t>::max()||
         r.bytes>std::numeric_limits<std::uint64_t>::max()-r.offset)return {};
      weight[i]=std::max(weight[i],static_cast<std::size_t>(r.bytes));
    }
    auto deps=after[i];
    for(std::size_t j=0;j<i;++j){
      bool conflict=graph_stream(commands[j])==stream||c.op==MemoryOp::kernel_launch||commands[j].op==MemoryOp::kernel_launch;
      for(std::size_t p=0;p<counts[j];++p)for(std::size_t q=0;q<counts[i];++q){
        const auto& x=ranges[j][p];const auto& y=ranges[i][q];
        conflict=conflict||((x.write||y.write)&&copy_graph_overlap(x.handle,x.offset,x.bytes,y.handle,y.offset,y.bytes));
      }
      if(conflict)deps|=std::uint32_t{1}<<j;
      if((deps&(std::uint32_t{1}<<j))&&graph_stream(commands[j])!=stream)plan.event_mask|=std::uint32_t{1}<<j;
    }
    plan.predecessors[i]=deps;
  }
  std::uint32_t done=0;std::size_t out=0;
  while(out<commands.size()){
    std::uint32_t ready=0;
    for(std::size_t i=0;i<commands.size();++i)
      if(!(done&(std::uint32_t{1}<<i))&&!(plan.predecessors[i]&~done))ready|=std::uint32_t{1}<<i;
    if(!ready)return {};
    ++plan.waves;
    while(ready){
      std::size_t best=commands.size();
      for(std::size_t i=0;i<commands.size();++i)
        if((ready&(std::uint32_t{1}<<i))&&(best==commands.size()||weight[i]>weight[best]))best=i;
      const auto bit=std::uint32_t{1}<<best;
      plan.order[out++]=best;done|=bit;ready&=~bit;
    }
  }
  return result;
}
// Small ordered commands only; staged data requires a separate credit policy.
inline bool command_window_valid(const SubmissionCommand& cmd,std::uint32_t features) noexcept{
  return !cmd.staged()&&cmd.valid(features);
}
inline std::size_t command_window_bytes(const SubmissionCommand& cmd) noexcept{
  return command_window_header+48+(cmd.op==MemoryOp::kernel_launch?20*cmd.arg_count:0);
}
struct SubmissionResult {
  bool attempted=false;
  MemoryStatus status=MemoryStatus::driver_error;
  std::uint64_t receipt=0;
};
inline constexpr std::uint32_t memory_reply_opcode=39;
inline constexpr std::uint32_t memory_min_frame=40;
struct MemoryReply { IoStatus io=IoStatus::error; MemoryStatus status=MemoryStatus::driver_error; std::uint64_t handle=0; std::vector<std::uint8_t> data; };
using MemoryFactory=std::function<std::unique_ptr<MemoryBackend>(std::uint32_t,MemoryStatus&)>;
class MemoryDispatcher {
public:
  MemoryStatus maintain_idle_staging(){if(peer_){auto rc=peer_->reclaim_direct(false);if(rc!=MemoryStatus::ok)return rc;}return session_?session_->maintain_idle_staging():MemoryStatus::ok;}
  MemoryDispatcher(Capabilities,MemoryFactory,std::uint64_t byte_limit,std::size_t object_limit,DeviceBackend* devices=nullptr,std::unique_ptr<PeerTransfer> peer={});
  std::optional<Frame> dispatch(const Frame&);
  using SideExecutor=std::function<Frame(const Frame&)>;
  using SidePump=std::function<bool(const SideExecutor&)>;
  std::optional<Frame> dispatch_ordered_peer(const Frame&,std::uint64_t stream,std::uint64_t event,const SidePump& pump={});
  // Prevalidate the entire bounded group, execute on the session owner in
  // logical order, then schedule complete responses by wire size.
  std::optional<std::vector<Frame>> dispatch_read_response_window(const Frame&);
  // Entire envelope admitted before execution. Callback owns each reply;
  // false stops further dispatch (e.g. connection teardown).
  IoStatus stream_read_response_window(const Frame&,const std::function<bool(Frame&&)>&);
  using ResponseSink=std::function<bool(Frame&&,ResponsePiece)>;
  IoStatus stream_submission(const Frame&,const ResponseSink&);
  IoStatus stream_collection(const Frame&,const ResponseSink&);
private:
  IoStatus execute_read_group(const Frame&,const std::function<bool(Frame&&)>&);
  std::optional<Frame> dispatch_impl(const Frame&,const ResponseSink*,std::uint64_t peer_stream=0,std::uint64_t peer_event=0,const SidePump* pump=nullptr);
  DeviceBackend* devices_=nullptr;
  Capabilities caps_;
  MemoryFactory factory_;
  std::uint64_t bytes_;
  std::size_t objects_;
  std::unique_ptr<MemorySession> session_;
  std::unique_ptr<PeerTransfer> peer_;
  std::optional<DeviceUuid> expected_uuid_;
  std::uint32_t last_id_=1;
  bool closed_=false;
  struct UploadWindow {std::uint64_t handle=0,base=0,total=0,advanced=0;std::uint32_t count=0,index=0;bool stopped=false,scoped=false;};
  UploadWindow upload_window_{};
  std::optional<Frame> dispatch_upload_window(const Frame&);
  struct CopyWindow {std::uint32_t count=0,index=0;std::uint64_t last_receipt=0;bool stopped=false;bool mixed=false;};
  CopyWindow copy_window_{};
  std::optional<Frame> dispatch_copy_window(const Frame&);
  struct BulkWindow {std::uint32_t count=0,index=0;std::size_t tx=0,rx=0;bool stopped=false;};
  BulkWindow bulk_window_{};
  std::optional<Frame> dispatch_bulk_window(const Frame&);
  std::optional<Frame> dispatch_copy_graph(const Frame&);
  std::optional<Frame> execute_submission_graph(std::uint32_t,std::span<const SubmissionCommand>,std::span<const std::uint32_t>);
};
// Owns the authenticated stream for the duration of the session, including cleanup.
// Caller must perform authentication and admission control first. A negotiated
// stream worker adds one dedicated dispatcher owner; TLS stays on the caller. 
IoStatus serve_memory_session(std::unique_ptr<TlsStream>,Capabilities,MemoryFactory,std::uint64_t,std::size_t,std::chrono::milliseconds idle_timeout,DeviceBackend* devices=nullptr,std::unique_ptr<PeerTransfer> peer={});
struct TransferResult {
  IoStatus io=IoStatus::error;
  MemoryStatus status=MemoryStatus::driver_error;
  std::uint64_t completed=0;
};
// Owner-thread counters; frame bytes exclude TLS/TCP/IP overhead.
// Complete frames only; a failed partial write/read is not counted as bytes.
struct RpcMetrics {
  std::uint64_t requests=0,tx_frames=0,rx_frames=0,tx_bytes=0,rx_bytes=0;
  std::uint64_t io_errors=0,status_errors=0,invalid_batch_replies=0;
  std::uint64_t total_ns=0,max_ns=0;
  std::uint64_t submission_batches=0,submission_records=0,submission_ok=0,submission_skipped=0;
  std::uint64_t collection_batches=0,collection_records=0,collection_ok=0,collection_bytes=0;
  std::uint64_t collection_partial=0,collection_not_ready=0;
  std::uint64_t pipeline_windows=0,pipeline_requests=0,pipeline_peak_inflight=0,pipeline_failures=0;
  std::uint64_t upload_window_ok_bytes=0,upload_window_skipped=0;
  std::uint64_t read_scheduler_windows=0,read_scheduler_reordered=0;
  std::uint64_t read_scheduler_request_peak=0,read_scheduler_reply_peak=0;
  std::uint64_t read_response_groups=0,read_response_records=0,read_stream_groups=0;
  std::uint64_t tls_exchange_windows=0,tls_exchange_failures=0;
  std::uint64_t staged_scatter_batches=0,staged_scatter_upload_bytes=0,submission_stream_batches=0;
  std::uint64_t copy_graph_batches=0,copy_graph_nodes=0,copy_graph_waves=0;
  std::uint64_t submission_graph_batches=0,submission_graph_nodes=0,submission_graph_waves=0;
  std::uint64_t collection_direct_batches=0,collection_direct_bytes=0,collection_stream_batches=0;
  std::uint64_t bulk_windows=0,bulk_upload_bytes=0,bulk_download_bytes=0,bulk_skipped=0;
  std::uint64_t bulk_tx_peak=0,bulk_rx_peak=0;
  // Cumulative exchange counts in <=100us, <=1ms, <=10ms, <=100ms, >100ms bins.
  std::array<std::uint64_t,5> latency_bins{};
  std::string json()const;
};
class RemoteMemory {
public:
  RemoteMemory(std::unique_ptr<TlsStream>,Capabilities,std::uint32_t first_request=2);
  ~RemoteMemory();
  bool active()const noexcept{return bool(stream_);}
  void set_cancellation(std::shared_ptr<const IoCancellation>) noexcept;
  // Read/reset only on the session owner, never concurrently with RPCs.
  RpcMetrics metrics()const noexcept{return metrics_;}
  void reset_metrics()noexcept{metrics_={};}
  // Owner thread only. Selection still requires the negotiated extension.
  void enable_read_scheduler(bool enabled=true)noexcept{prefer_read_scheduler_=enabled;}
  void enable_tls_exchange(bool enabled=true)noexcept{prefer_tls_exchange_=enabled;}
  void enable_bulk_window(bool enabled=true)noexcept{prefer_bulk_window_=enabled;force_bulk_window_=enabled;}
  // Synchronous mixed HtoD/DtoH, in request order. Outer success means
  // validated result vector; execution may have failed partway through.
  // Caller keeps input immutable, outputs writable, and avoids aliasing
  // the result array with transfer buffers for the duration of this call.
  MemoryReply transfer_bulk_window(std::span<const BulkTransfer>,std::span<BulkResult>,TcpDeadline);
  // Packed host buffer, equal-sized nonoverlapping remote shards.
  // Prefer negotiated bounded windows; fallback only before submission.
  TransferResult transfer_strided(std::uint64_t handle,std::uint64_t offset,std::uint64_t stride,
    std::size_t shard_bytes,std::span<const std::uint8_t> upload,std::span<std::uint8_t> download,TcpDeadline);
  MemoryReply reset_context(TcpDeadline);
  MemoryReply memory_info(TcpDeadline);
  MemoryReply transfer_credits(TransferCredits&,TcpDeadline);
  MemoryReply reserve_staging(bool download,std::uint64_t count,TcpDeadline);
  MemoryReply cancel_staging_wait(TcpDeadline);
  MemoryReply query_transfer(std::uint64_t receipt,TcpDeadline);
  MemoryReply query_transfers(std::span<const std::uint64_t>,std::span<MemoryStatus>,TcpDeadline);
  // Single connection owner, bounded ordered read-only requests. All-or-none
  // publication of query evidence; no replay after transport failure.
  MemoryReply query_transfers_pipelined(std::span<const std::uint64_t>,std::span<MemoryStatus>,TcpDeadline);
  // Outer success means a validated result vector, not all commands succeeded.
  MemoryReply submit_batch(std::span<const SubmissionCommand>,std::span<SubmissionResult>,TcpDeadline);
  // Explicit mixed ordered window, useful to callers and authenticated tests.
  MemoryReply submit_command_window(std::span<const SubmissionCommand>,std::span<SubmissionResult>,TcpDeadline);
  // Explicit dependency contract, not a replacement for CUDA FIFO batches.
  // Results indexed by input node; execution prefix is in planned order.
  // Success means enqueued, not completed. Caller orders external work.
  MemoryReply submit_copy_graph(std::span<const CopyGraphNode>,std::span<SubmissionResult>,TcpDeadline);
  // Explicit mixed graph, after masks refer to earlier input indices.
  // Kernel effects are conservatively global; DtoH receipts are tickets.
  MemoryStatus validate_graph(std::span<const SubmissionCommand>,std::span<const std::uint32_t> after)const noexcept;
  MemoryReply submit_graph(std::span<const SubmissionCommand>,std::span<const std::uint32_t> after,std::span<SubmissionResult>,TcpDeadline);
  MemoryReply open(std::uint32_t ordinal,TcpDeadline);
  MemoryReply open(std::uint32_t ordinal,const DeviceUuid&,TcpDeadline);
  MemoryReply allocate(std::uint64_t,TcpDeadline);
  MemoryReply free(std::uint64_t,TcpDeadline);
  MemoryReply collective_acquire(std::uint64_t,TcpDeadline);
  MemoryReply collective_release(std::uint64_t,TcpDeadline);
  MemoryReply upload(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  MemoryReply download(std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply copy(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  // Collective-specific positive completion; old peers use original RPCs.
  MemoryReply collective_copy(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply prepare_integer_average(TcpDeadline);
  MemoryReply integer_average(IntegerAverage,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,unsigned,TcpDeadline);
  MemoryReply prepare_integer_reduce(TcpDeadline);
  MemoryReply reduce_integer(IntegerReduce,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply prepare_arithmetic(TcpDeadline);
  MemoryReply reduce_arithmetic(NativeArithmetic,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,unsigned,TcpDeadline);
  MemoryReply prepare_extrema(TcpDeadline);
  MemoryReply reduce_extrema(NativeExtrema,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply prepare_reduce_f64(TcpDeadline);
  MemoryReply reduce_add_f64(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply prepare_narrow_reduce(TcpDeadline);
  MemoryReply narrow_reduce(NarrowReduce,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply collective_add_f32(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply copy_async(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply upload_async(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,std::uint64_t,TcpDeadline);
  MemoryReply download_async(std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply collect_download(std::uint64_t,std::uint64_t,TcpDeadline);
  // Only the validated consumed prefix is copied to the supplied scratch.
  TransferResult collect_download_batch(std::span<const DownloadRequest>,std::span<std::uint8_t>,TcpDeadline);
  MemoryReply close(TcpDeadline);
  MemoryReply stream_create(TcpDeadline);
  MemoryReply stream_destroy(std::uint64_t,TcpDeadline);
  MemoryReply stream_sync(std::uint64_t,TcpDeadline);
  MemoryReply stream_query(std::uint64_t,TcpDeadline);
  MemoryReply event_create(TcpDeadline);
  MemoryReply event_destroy(std::uint64_t,TcpDeadline);
  MemoryReply event_record(std::uint64_t event,std::uint64_t stream,TcpDeadline);
  MemoryReply event_sync(std::uint64_t,TcpDeadline);
  MemoryReply event_query(std::uint64_t,TcpDeadline);
  MemoryReply stream_wait_event(std::uint64_t stream,std::uint64_t event,TcpDeadline);
  MemoryReply context_sync(TcpDeadline);
  bool supports_peer_transfer()const noexcept{return peer_transfer_enabled(caps_);}
  bool supports_peer_directory()const noexcept{return peer_directory_enabled(caps_);}
  bool supports_peer_locality()const noexcept{return supports_peer_directory()&&caps_.extensions.has(extension_peer_locality);}
  MemoryReply peer_locality(std::uint64_t&,TcpDeadline);
  bool supports_peer_reuse()const noexcept{return peer_reuse_enabled(caps_);}
  bool supports_peer_recovery()const noexcept{return supports_peer_reuse()&&caps_.extensions.has(extension_peer_recovery);}
  MemoryReply peer_channel_probe(std::uint64_t peer,bool outgoing,TcpDeadline);
  MemoryReply peer_channel_reset(std::uint64_t peer,bool outgoing,TcpDeadline);
  MemoryReply peer_stats(PeerTransportStats&,TcpDeadline);
  MemoryReply peer_ipc_stats(PeerIpcStats&,TcpDeadline);
  MemoryReply peer_route_stats(std::uint64_t peer,PeerRouteStats&,TcpDeadline);
  bool supports_peer_route_stats_v2()const noexcept{return peer_route_stats_v2_enabled(caps_);}
  bool supports_peer_ipc_consent()const noexcept{return supports_peer_directory()&&caps_.extensions.has(extension_peer_ipc_consent);}
  bool supports_peer_rdma()const noexcept{return supports_peer_directory()&&caps_.extensions.has(extension_peer_rdma);}
  bool supports_peer_rdma_fragments()const noexcept{return supports_peer_rdma()&&caps_.extensions.has(extension_peer_rdma_fragments);}
  bool supports_peer_gdr_aead()const noexcept{return supports_peer_rdma()&&caps_.extensions.has(extension_peer_gdr_aead);}
  bool supports_peer_gdr_reuse()const noexcept{return supports_peer_gdr()&&supports_peer_rdma_reuse()&&caps_.extensions.has(extension_peer_gdr_reuse);}
  bool supports_peer_gdr()const noexcept{return supports_peer_rdma()&&caps_.extensions.has(extension_peer_gdr);}
  bool supports_peer_rdma_reuse()const noexcept{return supports_peer_rdma()&&supports_peer_reuse()&&caps_.extensions.has(extension_peer_rdma_reuse);}
  bool supports_peer_link_samples()const noexcept{return peer_link_samples_enabled(caps_);}
  MemoryReply peer_link_samples(PeerLinkTable&,TcpDeadline);
  MemoryReply gpu_location(GpuLocation&,TcpDeadline);
  MemoryReply gpu_topology(const DeviceUuid& target,GpuTopology&,TcpDeadline);
  MemoryReply nvlink_topology(const DeviceUuid& target,NvlinkTopology&,TcpDeadline);
  MemoryReply peer_directory(PeerDirectory&,TcpDeadline);
  MemoryReply peer_prepare(std::uint64_t,std::uint64_t,std::uint64_t,PeerTicket&,TcpDeadline,std::uint64_t source=0,bool reuse=false,bool source_ipc=false,bool source_rdma=false,bool source_rdma_reuse=false,bool source_gdr=false,bool source_gdr_reuse=false,bool source_gdr_aead=false,bool source_rdma_fragments=false);
  MemoryReply peer_receive(TcpDeadline);
  // Queue exactly one owner-lane peer operation; successful admission
  // returns a receipt, NOT evidence of transfer completion. Until the
  // receipt is consumed, only peer_completion is allowed on this session.
  bool supports_peer_completion()const noexcept{return peer_completion_enabled(caps_);}
  MemoryReply peer_receive_start(TcpDeadline);
  MemoryReply peer_send_start(std::uint64_t,std::uint64_t,std::uint64_t,const PeerTicket&,TcpDeadline,std::uint64_t destination=0,bool reuse=false);
  MemoryReply peer_completion(std::uint64_t receipt,TcpDeadline);
  // The explicit stream is fenced before peer access; on successful
  // transfer record the completion event on that stream. The event is
  // usable only after a successful peer_completion receipt.
  bool supports_peer_ordered()const noexcept{return peer_ordered_enabled(caps_);}
  bool supports_peer_side_work()const noexcept{return peer_side_work_enabled(caps_);}
  bool supports_peer_send_side_work()const noexcept{return peer_send_side_work_enabled(caps_);}
  // Only transport-declared ordered peer rendezvous safe points accept these.
  // limit means no work submitted; successful result is a normal DMA/
  // reduction receipt, not peer completion. All handles are distinct
  // from the protected receive allocation; explicit independent stream.
  MemoryReply peer_side_work(std::uint64_t peer_receipt,MemoryOp operation,std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,std::uint64_t stream,TcpDeadline);
  MemoryReply peer_receive_ordered(std::uint64_t stream,std::uint64_t event,TcpDeadline);
  MemoryReply peer_send_ordered(std::uint64_t handle,std::uint64_t offset,std::uint64_t bytes,const PeerTicket&,std::uint64_t stream,std::uint64_t event,TcpDeadline,std::uint64_t destination=0,bool reuse=false);
  MemoryReply peer_send(std::uint64_t,std::uint64_t,std::uint64_t,const PeerTicket&,TcpDeadline,std::uint64_t destination=0,bool reuse=false);
  MemoryReply peer_cancel(TcpDeadline);
  bool supports_integer_average_partial()const noexcept{return integer_average_partial_enabled(caps_);}
  bool supports_integer_average()const noexcept{return integer_average_enabled(caps_);}
  bool supports_integer_reduce()const noexcept{return integer_reduce_enabled(caps_);}
  bool supports_arithmetic()const noexcept{return arithmetic_enabled(caps_);}
  bool supports_extrema()const noexcept{return extrema_enabled(caps_);}
  bool supports_reduce_f64()const noexcept{return reduce_f64_enabled(caps_);}
  bool supports_narrow_arithmetic()const noexcept{return narrow_arithmetic_enabled(caps_);}
  bool supports_narrow_extrema()const noexcept{return narrow_extrema_enabled(caps_);}
  bool supports_fp8_reduce()const noexcept{return fp8_reduce_enabled(caps_);}
  bool supports_reduce_f32()const noexcept{return reduce_f32_enabled(caps_);}
  bool supports_reduce_f32_async()const noexcept{return reduce_f32_async_enabled(caps_);}
  MemoryReply reduce_add_f32_async(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,std::uint64_t stream,TcpDeadline);
  MemoryReply prepare_reduce_f32(TcpDeadline);
  MemoryReply reduce_add_f32(std::uint64_t dst,std::uint64_t doff,std::uint64_t src,std::uint64_t soff,std::uint64_t bytes,TcpDeadline);
  MemoryReply load_ptx(std::string_view,TcpDeadline);
  MemoryReply load_image(ImageKind,std::span<const std::uint8_t>,TcpDeadline);
  MemoryReply unload_module(std::uint64_t,TcpDeadline);
  MemoryReply get_function(std::uint64_t,std::string_view,TcpDeadline);
  MemoryReply release_function(std::uint64_t,TcpDeadline);
  MemoryReply parameter_info(std::uint64_t,std::uint64_t,TcpDeadline);
  MemoryReply launch(std::uint64_t,std::uint64_t,LaunchShape,std::span<const KernelArg>,TcpDeadline);
  // One absolute deadline for all chunks; completed counts acknowledged bytes.
  TransferResult upload_async_all(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,std::uint64_t,TcpDeadline,std::span<std::uint64_t> receipts={});
  TransferResult upload_all(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  TransferResult collective_upload_all(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  TransferResult collective_download_all(std::uint64_t,std::uint64_t,std::span<std::uint8_t>,TcpDeadline);
  TransferResult upload_pipelined(std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  TransferResult download_all(std::uint64_t,std::uint64_t,std::span<std::uint8_t>,TcpDeadline);
  TransferResult download_pipelined(std::uint64_t,std::uint64_t,std::span<std::uint8_t>,TcpDeadline);
private:
  MemoryReply submit_staged_scatter(std::span<const SubmissionCommand>,std::size_t,TcpDeadline,MemoryOp);
  MemoryReply submit_ordered_window(std::span<const SubmissionCommand>,std::span<SubmissionResult>,TcpDeadline,bool mixed);
  bool prefer_copy_window_=false,prefer_command_window_=false,prefer_tls_exchange_=true,prefer_bulk_window_=true,force_bulk_window_=false;
  struct ReadRequest {std::array<std::uint64_t,3> words{};std::size_t expected=0;};
  using ReadSink=std::function<void(std::size_t,MemoryStatus,std::span<const std::uint8_t>)>;
  TransferResult upload_window_transfer(MemoryOp,std::uint64_t,std::uint64_t,std::span<const std::uint8_t>,TcpDeadline);
  MemoryReply read_pipeline_window(MemoryOp,std::span<const ReadRequest>,TcpDeadline,const ReadSink&);
  MemoryReply read_credit_window(MemoryOp,std::span<const ReadRequest>,TcpDeadline,const ReadSink&);
  bool prefer_read_scheduler_=true,prefer_submission_stream_=true,prefer_collection_stream_=true;
  MemoryReply call(MemoryOp,std::vector<std::uint8_t>,std::size_t expected,TcpDeadline,std::size_t records=0);
  std::unique_ptr<TlsStream> stream_;
  Capabilities caps_;
  std::uint32_t next_=2;
  std::uint64_t peer_receipt_=0;
  MemoryReply start_peer(MemoryOp,std::vector<std::uint8_t>,TcpDeadline,std::uint64_t stream=0,std::uint64_t event=0);
  RpcMetrics metrics_{};
  bool report_metrics_=false,prefer_query_pipeline_=false,prefer_read_pipeline_=true,prefer_write_pipeline_=true;
};
}
