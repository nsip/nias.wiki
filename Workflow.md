# Workflow

The NIAS workflow uses a chain of microservices, receiving content from a REST call, and passing it through different topics in Kafka. The chain of calls is summarised below.

## Summary

* HTTP POST _xml_ to  `/:topic/:stream/bulk` >> Kafka topic: `sifxml.bulkingest`, message: `TOPIC topic.stream` + _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ...
  * HTTP POST _xml_ to  `/:topic/:stream` >> Kafka topic: `sifxml.ingest`, message: `TOPIC topic.stream` + _xml_

* Kafka topic: `sifxml.bulkingest`, message: `TOPIC topic.stream` + _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ... >> Kafka topic: `sifxml.validated`, message: `TOPIC topic.stream 1:n:doc-id` + _xml-node1_, `TOPIC topic.stream 2:n:doc-id` + _xml-node2_, `TOPIC topic.stream 3:n:doc-id` + _xml-node3_ ...
  * Kafka topic: `sifxml.ingest`, message: `TOPIC topic.stream` + _xml_ ... >> Kafka topic: `sifxml.validated`, message: `TOPIC topic.stream 1:n:doc-id` + _xml-node1_, `TOPIC topic.stream 2:n:doc-id` + _xml-node2_, `TOPIC topic.stream 3:n:doc-id` + _xml-node3_ ...

* Kafka topic: `sifxml.validated`, message _m_ >> Kafka topic: `sifxml.processed`, message _m_ 


* Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `topic.stream.none`, message: _xml-node_
  * Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `topic.stream.low`, message: _redacted_extreme_(_xml-node_)
  * Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `topic.stream.medium`, message: _redacted_high_(_redacted_extreme_(_xml-node_))
  * Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `topic.stream.high`, message: _redacted_medium_(_redacted_high_(_redacted_extreme_(_xml-node_)))
  * Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `topic.stream.extreme`, message: _redacted_low_(_redacted_medium_(_redacted_high_(_redacted_extreme_(_xml-node_))))

* Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Kafka topic: `sms.indexer`, message: tuple representing graph information of _xml-node_
* Kafka topic: `sms.indexer`, message: tuple representing graph information of _xml-node_ >> Redis: sets representing the contribution of _xml-node_ to the graph of nodes

* Kafka topic: `sifxml.processed`, message: `TOPIC topic.stream m:n:doc-id` + _xml-node_ >> Moneta key: _xml-node_ RefId, value: _xml-node_

* HTTP POST _staffcsv_ to  `/:naplan/:csv_staff/` 
  * >> Kafka topic: `naplan.csv_staff`, message: _staffcsv_ 
  * >> Kafka topic: `sifxml.ingest `, message: `TOPIC naplan.sifxmlout_staff` + _csv2sif_(_staffcsv_) 
  * >> Kafka topic: `naplan.sifxmlout_staff.none `, message: _csv2sif_(_staffcsv_) 
  * >> Moneta key: `naplan.csv_staff`::LocalId(_staffcsv_), value: _staffcsv_
* HTTP POST _studentcsv_ to  `/:naplan/:csv/` >> Kafka topic: `naplan.csv`, message: _studentcsv_ 
  * >> Kafka topic: `sifxml.ingest `, message: `TOPIC naplan.sifxmlout` + _csv2sif_(_studentcsv_) 
  * >> Kafka topic: `sifxml.processed `, message: `TOPIC naplan.sifxmlout` + _csv2sif_(_studentcsv_) + Platform Student Identifier 
  * >> Kafka topic: `naplan.sifxmlout.none `, message: _csv2sif_(_studentcsv_)  + Platform Student Identifier 
  * >> Moneta key: `naplan.csv`::LocalId(_studentcsv_), value: _studentcsv_ 
  * >> Kafka topic: `naplan.filereport`, message: report on contents of file
* HTTP POST _staffxml_ to  `/:naplan/:sifxml_staff/` 
  * >> Kafka topic: `naplan.sifxml_staff.none`, message: _staffxml_ 
  * >> Kafka topic: `naplan.csvstaff_out `, message: _sif2csv_(_staffxml_) 
  * >> Moneta key: RefId(_staffxml_), value: _staffxml_
* HTTP POST _studentxml_ to  `/:naplan/:sifxml/` 
  * >> Kafka topic: `sifxml.processed`, message: _studentxml_ + Platform Student Identifier
  * >> Kafka topic: `naplan.sifxml.none`, message: _studentxml_ + Platform Student Identifier 
  * >> Kafka topic: `naplan.csv_out `, message: _sif2csv_(_studentxml_) 
  * >> Moneta key: RefId(_studentxml_), value: _studentxml_
  * >> Kafka topic: `naplan.filereport`, message: report on contents of file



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
  * **Output1**: Kafka stream `/:topic/:stream` 
    * **Content**: _json_
  * **Output2**: Kafka stream `json.storage` 
    * **Content**: _json_ with header `TOPIC: topic.stream`
  * **Constraints**: JSON less than 1 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP POST _csv_ to  `/:topic/:stream`  
    * **Format**: CSV
  * **Output1**: Kafka stream `/csv/errors` 
    * **Content**:  _csv_ errors
    * **Constraints**: CSV is malformed
  * **Output1**: Kafka stream `/csv/errors` 
    * **Content**:  _csv_ errors
    * **Constraints**: CSV violates CSV schema, for specific topics with defined schemas (`naplan.csv_staff`, `naplan.csv`)
  * **Output3**: Kafka stream `/:topic/:stream` 
    * **Content**:  _csv_ parsed into JSON
    * **Constraints**: CSV is valid
  * **Output4**: Kafka stream `json.storage` 
    * **Content**:  _csv_ parsed into JSON with header `TOPIC: topic.stream`
    * **Constraints**: CSV is valid
  * **Constraints**: XML less than 1 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP POST _xml_ to  `/:topic/:stream/bulk`  
    * **Format**: XML, assumed to be SIF collection
  * **Output**: Kafka stream **sifxml.bulkingest**
    * **Content**: _xml_ with header `TOPIC: topic.stream`, split up into blocks of 950 KB, each but the last terminating in `===snip nn===`
  * **Constraints**: XML less than 500 MB

* `ssf/ssf_server.rb` 
  * **Input**: HTTP GET from  `/:topic/:stream`  
  * **Output**: Stream of messages from Kafka stream `/:topic/:stream`
    * **Content**: JSON objects with keys `data`, `key`, `consumer_offset`, `hwm` (= highwater mark), `restart_from` (= next offset)

* `ssf/ssf_server.rb`
  * **Input**: HTTP GET from `/csverrors`
  * **Output**: Stream of messages from Kafka streams `csv.errors`, `sifxml.errors`, `naplan.srm_errors`
    * **Content*: Header: `m:n:i type` followed by the error message
      * type: type of error reported
      * m: ordinal number of message within the error type
      * n: total number of error messages within the error type
      * i: record id, if the errors are being reported per record rather than for an entire file

## SSF microservices

* `cons-prod-sif-bulk-ingest-validate.rb`
  * **Input**: Kafka stream **sifxml.bulkingest**
    * **Format**: sequence of XML fragments _xml-fragment1_, _xml-fragment2_, _xml-fragment3_, all but the last terminating in `===snip nn===`; whole message has header `TOPIC: topic.stream`
  * **Output 1**: Kafka stream **sifxml.errors**
    * **Content**: All well-formedness or validation errors from parsing _xml_, the concatenation of _xml-fragment1_, _xml-fragment2_, _xml-fragment3_ ... (with `===snip nn===` stripped out)
    * **Constraint**: _xml_ is malformed or invalid
  * **Output 2**: Kafka stream **sifxml.validated**
    * **Content**: _xml-node1_, _xml-node2_, _xml-node3_, ... : one message for each child node of _xml_, each message with header `TOPIC: topic.stream m:n:doc-id` (m-th record out of n, with a hash used to identify the document that the messages came from)
    * **Constraint**: _xml_ is valid

* `cons-prod-sif-ingest-validate.rb` 
  * **Input**: Kafka stream **sifxml.ingest**
    * **Format**: SIF/XML collection _xml_
  * **Output 1**: Kafka stream **sifxml.errors**
    * **Content**: All well-formedness or validation errors from parsing _xml_. Add CSV original line if SIF document originates in CSV.
    * **Constraint**: _xml_ is malformed or invalid
  * **Output 2**: Kafka stream **sifxml.validated**
    * **Content**: _xml-node1_, _xml-node2_, _xml-node3_, ... : one message for each child node of _xml_, each message with header `TOPIC: topic.stream m:n:doc-id` (m-th record out of n, with a hash used to identify the payload that the messages came from)
    * **Constraint**: _xml_ is valid

* `cons-prod-sif-process.rb` 
  * **Input**: Kafka stream **sifxml.ingest**
    * **Format**: SIF/XML collection _xml_
  * **Output 1**: Kafka stream **sifxml.processed**
    * **Content**: _xml_ subject to any needed processing


* `cons-prod-privacyfilter.rb`  
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: SIF/XML object _xml-node_ with header `TOPIC: topic.stream m:n:doc-id`
  * **Output 1**: Kafka stream `topic.stream`.**none**
    * **Content**: _xml-node_ with all content matching xpaths in privacyfilters/
  * **Output 2**: Kafka stream `topic.stream`.**low**
    * **Content**: _xml-node_ with all content matching xpaths in `privacyfilters/extreme.xpath` redacted
  * **Output 3**: Kafka stream `topic.stream`.**medium**
    * **Content**: _xml-node_ with all content matching xpaths in `privacyfilters/extreme.xpath`, `privacyfilters/high.xpath` redacted
  * **Output 4**: Kafka stream `topic.stream`.**high**
    * **Content**: _xml-node_ with all content matching xpaths in `privacyfilters/extreme.xpath`, `privacyfilters/high.xpath`, `privacyfilters/medium.xpath` redacted
  * **Output 5**: Kafka stream `topic.stream`.**extreme**
    * **Content**: _xml-node_ with all content matching xpaths in `privacyfilters/extreme.xpath`, `privacyfilters/high.xpath`, `privacyfilters/medium.xpath`, `privacyfilters/low.xpath` redacted

## SMS microservices

* `cons-prod-sif-parser.rb`
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: SIF/XML object _xml-node_ with header `TOPIC: topic.stream m:n:doc-id`
  * **Output**: Kafka stream **sms.indexer**
    * **Content**: JSON tuple used to represent graphable information about _xml-node_: 
      * `type` => _xml-node_ name
      * `id` => _xml-node_ RefId
      * `links` => other GUIDs in _xml-node_
      * `label` => human-readable label of _xml-node_
      * `otherids` => any alternate identifiers in _xml-node_

* `cons-sms-indexer.rb`
  * **Input**: Kafka stream **sms.indexer**
    * **Format**: JSON tuple used to represent graphable information about _xml-node_
  * **Output**: Redis database
    * **Content**: Sets representing the contribution of _xml-node_ to the graph of nodes

* `cons-sms-storage.rb`
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: SIF/XML object _xml-node_ with header `TOPIC: topic.stream m:n:doc-id`
  * **Output**: Moneta Key/Value database
    * **Content**: Key: _xml-node_ RefId; Value: _xml-node_

* `cons-sms-json-storage.rb`
  * **Input**: Kafka stream **json.storage**
    * **Format**: JSON object _json_ with header `TOPIC: topic.stream m:n:doc-id`
  * **Output**: Moneta Key/Value database
    * **Content**: Key: _topic.stream::id_ (where id is extracted from record); Value: _json_

## NAPLAN microservices

* `cons-prod-csv2sif-staffpersonal-naplanreg-parser.rb`
  * **Input**: Kafka stream **naplan.csv_staff**
    * **Format**: CSV following NAPLAN specification for staff records 
  * **Output1**: Kafka stream **sifxml.ingest**
    * **Content**: `TOPIC: naplan.sifxmlout_staff` + `CSV line {linenumber}` + XML following NAPLAN specification for staff records
    * **Constraint**: CSV record has NAPLAN staff header LocalStaffId 
    * Note: this payload will be validated as all other SIF payloads. If valid, it will end up on `naplan.sifxmlout_staff.none`
  * **Output2**: Kafka stream **csv.errors**
    * **Content**: Alert that wrong record type uploaded
    * **Constraint**: CSV record has NAPLAN student header LocaStaffId 

* `cons-prod-csv2sif-studentpersonal-naplanreg-parser.rb`
  * **Input**: Kafka stream **naplan.csv**
    * **Format**: CSV following NAPLAN specification for student records
  * **Output1**: Kafka stream **sifxml.ingest**
    * **Content**: `TOPIC: naplan.sifxmlout` + `CSV line {linenumber}` + XML following NAPLAN specification for student records
    * **Constraint** : JSON of CSV validates against `sms/services/naplan.student.json`
    * Note: this payload will be validated as all other SIF payloads. If valid, it will end up on `naplan.sifxmlout.none`
  * **Output2**: Kafka stream **csv.errors**
    * **Content**: Alert that wrong record type uploaded
    * **Constraint**: CSV record has NAPLAN staff header LocalId 

* `cons-prod-sif2csv-studentpersonal-naplanreg-parser.rb`
  * **Input**: Kafka stream **naplan.sifxml_staff.none**
    * **Format**: XML following NAPLAN specification for staff records
  * **Output**: Kafka stream **naplan.csvstaff_out**
    * **Content**: CSV following NAPLAN specification for staff records

* `cons-prod-sif2scv-studentpersonal-naplanreg-parser.rb`
  * **Input**: Kafka stream **naplan.sifxml.none**
    * **Format**: XML following NAPLAN specification for student records
  * **Output**: Kafka stream **naplan.csv_out**
    * **Content**: CSV following NAPLAN specification for student records

* `cons-prod-studentpersonal-naplanreg-unique-ids-storage.rb`
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: XML following NAPLAN specification for student records
  * **Output1**: Redis database
    * **Content**: Key: _school+localid::(ASL School Id + Local Id)_ ; Value: XML RefId
    * **Constraint**: Key is unique in Redis
  * **Output2**: Redis database
    * **Content**: Key: _school+name+dob::(ASL School Id + Given Name + Last Name + Date Of Birth)_ ; Value: XML RefId
    * **Constraint**: Key is unique in Redis
  * **Output3**: Kafka stream **naplan.srm_errors**
    * **Content**: Error report on duplicate key
    * **Constraint**: Key _school+localid::(ASL School Id + Local Id)_ is not unique in Redis; Key: _school+name+dob::(ASL School Id + Given Name + Last Name + Date Of Birth)_ is not unique in Redis, and _xml_ has not been converted from CSV file
  * **Output3**: Kafka stream **naplan.srm_errors**
    * **Content**: Error report on duplicate key
    * **Constraint**: Key _school+localid::(ASL School Id + Local Id)_ is not unique in Redis; Key: _school+name+dob::(ASL School Id + Given Name + Last Name + Date Of Birth)_ is not unique in Redis, and _xml_ has been converted from CSV file, containing a comment with CSV line number

* `cons-prod-naplan-studentpersonal-process-sif.rb`
  * **Input**: Kafka stream **sifxml.validated**
    * **Format**: XML following NAPLAN specification for student records
  * **Output**: Kafka stream **sifxml.processed**
    * **Content**: XML following NAPLAN specification for student records + Platform Student Identifier (if not already supplied)
    * **Constraint**: XML source topic is `naplan.sifxml` or `naplan.sifxmlout`

* `cons-prod-sif2csv-SRM-validate.rb`
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: XML following NAPLAN specification for student records
  * **Output**: Kafka stream **naplan.srm_errors**
    * **Content**: Any instances where XML violates the Student Registration Management system's validation rules
    * **Constraint**: XML source topic is `naplan.sifxml` or `naplan.sifxml_staff`

* `cons-prod-file-report.rb`
  * **Input**: Kafka stream **sifxml.processed**
    * **Format**: XML following NAPLAN specification for student records
  * **Output**: Kafka stream **naplan.filereport**
    * **Content**: Report of number of schools, students, and student per year level, for each new doc-id seen (representing a new payload loaded into NIAS)
    * **Constraint**: XML source topic is `naplan.sifxml` or `naplan.sifxml_staff`
