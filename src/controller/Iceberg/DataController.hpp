#ifndef DATA_CONTROLLER_HPP
#define DATA_CONTROLLER_HPP

#include <fstream>
#include <sys/mman.h>
#include <sys/stat.h>

#include <arrow/io/api.h>

#include <btrblocks/arrow/DirectoryReader.hpp>
#include <btrblocks.hpp>
#include <fmt/format.h>

#include "oatpp/web/server/api/ApiController.hpp"
#include "oatpp/json/ObjectMapper.hpp"
#include "oatpp/macro/codegen.hpp"
#include "oatpp/macro/component.hpp"



#include "pqxx/pqxx"

#include OATPP_CODEGEN_BEGIN(ApiController) //<- Begin Codegen

#include "oatpp/json/Serializer.hpp"
#include <oatpp/async/Executor.hpp>

#include "../../virtualization/VirtualizedFile.hpp"
#include "../../virtualization/PostgresBufferedFile.hpp"
#include "EvictionJob.hpp"

class DataController final : public oatpp::web::server::api::ApiController {
    static thread_local pqxx::connection conn;
    oatpp::async::Executor executor{1};
public:
    explicit DataController(const std::shared_ptr<oatpp::web::mime::ContentMappers>& apiContentMappers)
        : oatpp::web::server::api::ApiController(apiContentMappers) {
    }

private:
    oatpp::json::ObjectMapper objectMapper;
    std::unordered_map<std::string, std::shared_ptr<VirtualizedFile>> tableFiles;

public:
    static std::shared_ptr<DataController> createShared(
            OATPP_COMPONENT(std::shared_ptr<oatpp::web::mime::ContentMappers>, apiContentMappers) // Inject ContentMappers
    ){
        return std::make_shared<DataController>(apiContentMappers);
    }

    ENDPOINT("HEAD", "/data/{fileName}", headData,
             REQUEST(std::shared_ptr<IncomingRequest>, request),
             PATH(String, fileName)){
        std::cout << "here " << *fileName << " ef" <<  std::endl;
	const std::string_view fileNameView(*fileName);
        std::string tableName(fileNameView.begin(), fileNameView.size() - 8);
	if (tableName.ends_with(".wal")) return createResponse(Status::CODE_404, "NO WAL");
        if (tableFiles.find(tableName) == tableFiles.end()){
            tableFiles[tableName] = VirtualizedFile::createFileAbstraction(tableName);
        }
        auto& file = tableFiles[tableName];
        if (file == nullptr) {
            return createResponse(Status::CODE_404, "Not found");
        }
        auto response = createResponse(Status::CODE_200, "");
        S3InterfaceUtils::putByteSizeHeader(response, file->size());
        return response;
    }

    ENDPOINT("GET", "/data/{fileName}", getData,
             REQUEST(std::shared_ptr<IncomingRequest>, request),
             PATH(String, fileName)){
	std::cout << "trying get" << std::endl;
	const std::string_view fileNameView(*fileName);
        const std::string tableName(fileNameView.begin(), fileNameView.size() - 8);
        if (!tableFiles.contains(tableName)){
            tableFiles[tableName] = VirtualizedFile::createFileAbstraction(tableName);
        }
        const auto range = S3InterfaceUtils::extractRange(request, tableFiles[tableName]->size());
        if (range.begin == 0 && range.end == 0) return createResponse(Status::CODE_200, "");
	std::cout << "getting data range " << range.begin << " " << range.end << " of " << tableFiles[tableName]->size() << std::endl;
        auto response = createResponse(Status::CODE_200, tableFiles[tableName]->getRange(range));
        S3InterfaceUtils::putByteSizeHeader(response, tableFiles[tableName]->size());
        return response;
    }

    ENDPOINT("HEAD", "/data/{tableName}/{fileName}", headNewData,
            REQUEST(std::shared_ptr<IncomingRequest>, request),
            PATH(String, tableName),
            PATH(String, fileName)) {
        std::cout << "here2" << std::endl;
	std::string pathFileName = *tableName + "/" + *fileName;
        if (tableFiles.find(pathFileName) == tableFiles.end()){
            tableFiles[pathFileName] = VirtualizedFile::createFileAbstraction(pathFileName);
        }
        auto& file = tableFiles[pathFileName];
        if (file == nullptr) {
            return createResponse(Status::CODE_404, "Not found");
        }
        auto response = createResponse(Status::CODE_200, "");
        S3InterfaceUtils::putByteSizeHeader(response, file->size());
        return response;
    }

    ENDPOINT("GET", "/data/{tableName}/{fileName}", getNewData,
             REQUEST(std::shared_ptr<IncomingRequest>, request),
             PATH(String, tableName),
             PATH(String, fileName)){
        std::cout << "trying get 2" << std::endl;
	std::string pathFileName = *tableName + "/" + *fileName;
        if (!tableFiles.contains(pathFileName)){
            tableFiles[tableName] = VirtualizedFile::createFileAbstraction(pathFileName);
        }

        const auto range = S3InterfaceUtils::extractRange(request, tableFiles[pathFileName]->size());
        std::cout << "getting data range " << range.begin << " " << range.end << " of " << tableFiles[pathFileName]->size() << std::endl;
        auto response = createResponse(Status::CODE_200, tableFiles[pathFileName]->getRange(range));
        S3InterfaceUtils::putByteSizeHeader(response, tableFiles[pathFileName]->size());
        return response;
    }

    ENDPOINT("DELETE", "/data/{tableName}/{fileName}", deleteData,
            REQUEST(std::shared_ptr<IncomingRequest>, request),
            PATH(String, tableName),
            PATH(String, fileName)) {
        std::cout << "delete request" << std::endl;
        std::cout << "------------------------------------------------" << std::endl;
        return createResponse(Status::CODE_200, "");
    }

    static void handleSingleFileUpload(pqxx::work& tx, const oatpp::String& fileName, pqxx::binarystring& bin_str, bool isDelete) {
        tx.exec("INSERT INTO BufferedFiles(file_name, finalized, size, isDelete) VALUES ($1, $2, $3, $4)",
            pqxx::params{*fileName, true, bin_str.size(), isDelete});
        auto fileId = std::get<0>(tx.query1<int>("SELECT file_id FROM BufferedFiles WHERE file_name = $1", pqxx::params{*fileName}));
        tx.exec("INSERT INTO BufferedData(file_id, part, content, size) VALUES ($1, $2, $3, $4)",
                   pqxx::params{fileId, 0, bin_str, bin_str.size()});
        tx.commit();
    }

    ENDPOINT("PUT", "/data/{tableName}/{fileName}", putData,
            REQUEST(std::shared_ptr<IncomingRequest>, request),
            PATH(String, tableName), PATH(String, fileName)) {
        pqxx::work tx{conn};
        std::cout << "put matched" << std::endl;
        auto parameters = request->getQueryParameters().getAll();
        const oatpp::data::share::StringKeyLabel label("partNumber");
        const auto content = request->readBodyToString();
        pqxx::binarystring bin_str(content.get()->data(), content.get()->size());

        try {
            if(parameters.contains(label)) {
                // multipart upload
                int partId;
                const auto [fst, snd] = parameters.equal_range(label);
                for (auto b = fst; b != snd; ++b) {
                    partId = atoi(b->second.std_str().c_str());
                }

                auto fileId = tx.exec("SELECT file_id FROM BufferedFiles WHERE file_name = $1", pqxx::params{*fileName}).one_row()[0].as<int>();

                tx.exec("INSERT INTO BufferedData(file_id, part, content, size) VALUES ($1, $2, $3, $4)",
                    pqxx::params{fileId, partId, bin_str, bin_str.size()});
                tx.exec("UPDATE BufferedFiles SET size = size + $1 WHERE file_id = $2", pqxx::params{bin_str.size(), fileId});
                tx.commit();
            }else {
               handleSingleFileUpload(tx, fileName, bin_str, false);
            }
            auto response = createResponse(Status::CODE_200, "");
            response->putHeader("ETag", "\"b54357faf0632cce46e942fa68356b38\"");
            return response;
        }catch (const std::exception& e) {
            std::cout << e.what() << std::endl;
            return createResponse(Status::CODE_500, "");
        }
    }

    ENDPOINT("PUT", "data/delete/{tableName}/{fileName}", putDeleteData,
            REQUEST(std::shared_ptr<IncomingRequest>, request),
            PATH(String, tableName), PATH(String, fileName)) {
        std::cout << "delete put matched" << std::endl;
        try {
            pqxx::work tx{conn};
            const auto content = request->readBodyToString();
            pqxx::binarystring bin_str(content.get()->data(), content.get()->size());
            handleSingleFileUpload(tx, fileName, bin_str, false);
            auto response = createResponse(Status::CODE_200, "");
            response->putHeader("ETag", "\"b54357faf0632cce46e942fa68356b38\"");
            return response;
        }catch (const std::exception& e) {
            std::cout << e.what() << std::endl;
            return createResponse(Status::CODE_500, "");
        }
    }

    ENDPOINT("GET", "/data/{tableName}/{fileName}", getBufferedData,
            REQUEST(std::shared_ptr<IncomingRequest>, request),
            PATH(String, tableName),
            PATH(String, fileName)) {
        /*const auto range = S3InterfaceUtils::extractRange(request, pbf.size());
        std::cout << range.begin << " " << range.end << std::endl;
        const auto response = pbf.getRange(range);
        return createResponse(Status::CODE_200, response);*/
    }

    ENDPOINT("POST", "/data/{tableName}/{fileName}", postData,
             REQUEST(std::shared_ptr<IncomingRequest>, request),
             PATH(String, tableName),
             PATH(String, fileName)){
        std::cout << fileName->c_str() << std::endl;
        const auto& params = request->getQueryParameters().getAll();
        const oatpp::data::share::StringKeyLabel label("uploadId");

        pqxx::work tx{conn};
        if (!params.contains(label)) {
            // initiate a multipart upload
            tx.exec("INSERT INTO BufferedFiles(file_name, finalized, size) VALUES ($1, $2, $3)",
                pqxx::params{*fileName, false, 0});
            tx.commit();

            std::string result = "<InitiateMultipartUploadResult>\n";
            result += "<Bucket>" + tableName + "</Bucket>\n";
            result += "<Key>" + fileName + "</Key>\n";
            result += "<UploadId>" + std::string("EXAMPLEJZ6e0YupT2h66iePQCc9IEbYbDUy4RTpMeoSMLPRe") + "</UploadId>\n";
            result += "</InitiateMultipartUploadResult>\n";

            auto response = createResponse(Status::CODE_200, result);
            return response;
        } else {
            // finalize a multipart upload
            tx.exec("UPDATE BufferedFiles SET finalized = true WHERE file_name = $1", pqxx::params{*fileName});
            tx.commit();
            executor.execute<EvictionJob>();
            return createResponse(Status::CODE_200, "");
        }
    }
};

#include OATPP_CODEGEN_END(ApiController) //<- End Codegen

#endif //DATA_CONTROLLER_HPP
