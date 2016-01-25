# Workflow

The NIAS workflow uses a chain of microservices, receiving content from a REST call, and passing it through different topics in Kafka. The chain of calls is summarised below.

## Summary

* HTTP POST _xml_ to  `/:topic/:stream/bulk` > Kafka topic `sifxml.bulkingest` message _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ...
  * HTTP POST _xml_ to  `/:topic/:stream` > Kafka topic `sifxml.ingest` message _xml_
* Kafka topic `sifxml.bulkingest` message _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ... > Kafka topic `sifxml.validated` message _xml-node1_, _xml-node2_, _xml-node3_ ...
  * Kafka topic `sifxml.ingest` message _xml_ ... > Kafka topic `sifxml.validated` message _xml-node1_, _xml-node2_, _xml-node3_ ...

## REST calls

* `ssf/ssf_server.rb` 
  * **Input**:  HTTP POST _xml_ to  `/:topic/:stream`  
    * **Format**: _xml_ : XML, assumed to be SIF collection
  * **Output**: Kafka stream **sifxml.ingest** 
    * **Content**: _xml_ with header `TOPIC: topic.stream`
  * **Constraints**: XML less than 1 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP POST _json_ to  `/:topic/:stream`  
    * **Format**: _json_ : JSON
  * **Output**: Kafka stream `/:topic/:stream` 
    * **Content**: _json_
  * **Constraints**: JSON less than 1 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP POST _csv_ to  `/:topic/:stream`  
    * **Format**: CSV
  * **Output**: Kafka stream `/:topic/:stream` 
    * **Content**:  _csv_ parsed into JSON
  * **Constraints**: XML less than 1 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP POST _xml_ to  `/:topic/:stream/bulk`  
    * **Format**: XML, assumed to be SIF collection
  * **Output**: Kafka stream **sifxml.bulkingest**
    * **Content**: _xml_ with header `TOPIC: topic.stream, split up into blocks of 950 KB, each but the last terminating in `===snip nn===`
  * **Constraints**: XML less than 500 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP GET from  `/:topic/:stream`  
  * **Output**: Stream of messages from Kafka stream `/:topic/:stream`
    * **Content**: JSON objects with keys `data`, `key`, `consumer_offset`, `hwm` (= highwater mark), `restart_from` (= next offset)

## SSF microservices

* `cons-prod-sif-bulk-ingest-validate.rb` : _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ...  in Kafka stream **sifxml.bulkingest**
  * **Input**: Kafka stream **sifxml.bulkingest**
    * **Format**: sequence of XML fragments, all but the last terminating in `===snip nn===`
  * **Output 1**: Kafka stream **sifxml.errors**
    * **Content**: All well-formedness or validation errors from parsing _xml_, the concatenation of _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ... (with `===snip nn===` stripped out)
    * **Constraint**: _xml_ is malformed or invalid
  * **Output 2**: Kafka stream **sifxml.validation**
    * **Content**: _xml-node1_, _xml-node2_, _xml-node3_, ... : one message for each child node of _xml_
    * **Constraint**: _xml_ is valid

* `cons-prod-sif-ingest-validate.rb` : _xml_ ...  in Kafka stream **sifxml.bulkingest**
  * **Input**: Kafka stream **sifxml.ingest**
    * **Format**: SIF/XML collection
  * **Output 1**: Kafka stream **sifxml.errors**
    * **Content**: All well-formedness or validation errors from parsing _xml_
    * **Constraint**: _xml_ is malformed or invalid
  * **Output 2**: Kafka stream **sifxml.validation**
    * **Content**: _xml-node1_, _xml-node2_, _xml-node3_, ... : one message for each child node of _xml_
    * **Constraint**: _xml_ is valid
