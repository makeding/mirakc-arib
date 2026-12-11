#pragma once

#include <map>
#include <memory>
#include <utility>

#include <rapidjson/document.h>
#include <tsduck/tsduck.h>

#include "jsonl_source.hh"
#include "packet_sink.hh"
#include "tsduck_helper.hh"

namespace {

// Collect complete NIT and SDT tables until the input stream ends. Satellite
// SDT[other] tables describe services outside the tuned transport.
class NetworkScanner final : public PacketSink,
                             public JsonlSource,
                             public ts::TableHandlerInterface {
 public:
  NetworkScanner() : demux_(context_) {
    demux_.setTableHandler(this);
    demux_.addPID(ts::PID_NIT);
    demux_.addPID(ts::PID_SDT);
  }

  bool HandlePacket(const ts::TSPacket& packet) override {
    demux_.feedPacket(packet);
    return true;
  }

  int GetExitCode() const override {
    return networks_.empty() ? EXIT_FAILURE : EXIT_SUCCESS;
  }

  void End() override {
    if (networks_.empty()) return;
    rapidjson::Document doc(rapidjson::kArrayType);
    auto& alloc = doc.GetAllocator();
    for (const auto& [network_id, nit] : networks_) {
      for (const auto& [id, transport] : nit->transports) {
        const auto index = transport.descs.search(0x43);
        if (index >= transport.descs.count()) continue;
        ts::SatelliteDeliverySystemDescriptor delivery(context_, *transport.descs[index]);
        if (!delivery.isValid()) continue;
        rapidjson::Value item(rapidjson::kObjectType);
        item.AddMember("networkId", network_id, alloc);
        item.AddMember("originalNetworkId", id.original_network_id, alloc);
        item.AddMember("transportStreamId", id.transport_stream_id, alloc);
        item.AddMember("frequencyHz", delivery.frequency, alloc);
        unsigned int remote_key = 0;
        const auto ts_info = transport.descs.search(ts::DID_ARIB_TS_INFORMATION);
        if (ts_info < transport.descs.count()) {
          ts::ARIBTSInformationDescriptor info(context_, *transport.descs[ts_info]);
          remote_key = info.remote_control_key_id;
        }
        item.AddMember("remoteControlKeyId", remote_key, alloc);
        rapidjson::Value services(rapidjson::kArrayType);
        const auto sdt = sdts_.find({id.original_network_id, id.transport_stream_id});
        if (sdt != sdts_.end()) {
          for (const auto& [sid, service] : sdt->second->services) {
            const auto type = service.serviceType(context_);
            if (!IsAudioVideoService(type)) continue;
            rapidjson::Value value(rapidjson::kObjectType);
            value.AddMember("sid", sid, alloc);
            value.AddMember("type", type, alloc);
            const auto name = service.serviceName(context_).toUTF8();
            value.AddMember("name", rapidjson::Value(name.c_str(), alloc), alloc);
            int logo = -1;
            const auto i = service.descs.search(ts::DID_ARIB_LOGO_TRANSMISSION);
            if (i < service.descs.count()) {
              ts::ARIBLogoTransmissionDescriptor d(context_, *service.descs[i]);
              if (d.logo_transmission_type == 1 || d.logo_transmission_type == 2) logo = d.logo_id;
            }
            value.AddMember("logoId", logo, alloc);
            services.PushBack(value, alloc);
          }
        }
        item.AddMember("services", services, alloc);
        doc.PushBack(item, alloc);
      }
    }
    FeedDocument(doc);
  }

 private:
  void handleTable(ts::SectionDemux&, const ts::BinaryTable& table) override {
    if (table.tableId() == ts::TID_NIT_ACT || table.tableId() == ts::TID_NIT_OTH) {
      auto nit = std::make_unique<ts::NIT>();
      nit->deserialize(context_, table);
      if (nit->isValid() && nit->is_current) networks_[nit->network_id] = std::move(nit);
    } else if (table.tableId() == ts::TID_SDT_ACT || table.tableId() == ts::TID_SDT_OTH) {
      auto sdt = std::make_unique<ts::SDT>(context_, table);
      if (sdt->isValid() && sdt->is_current) {
        auto key = std::make_pair(sdt->onetw_id, sdt->ts_id);
        sdts_[key] = std::move(sdt);
      }
    }
  }

  ts::DuckContext context_;
  ts::SectionDemux demux_;
  std::map<uint16_t, std::unique_ptr<ts::NIT>> networks_;
  std::map<std::pair<uint16_t, uint16_t>, std::unique_ptr<ts::SDT>> sdts_;
};

}  // namespace
