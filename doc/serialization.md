# Serialization Comparison
- same data serialize: key0:value0~key999:value999
```
-rw-rw-r--. 1 lotus lotus 42780 Dec  9 14:19 wal_1_json.log
-rw-rw-r--. 1 lotus lotus 34780 Dec  9 13:25 wal_1_bincode.log
-rw-rw-r--. 1 lotus lotus 32780 Dec  9 13:13 wal_1_cbor.log
-rw-rw-r--. 1 lotus lotus 17780 Dec  9 14:11 wal_1_postcard.log
```

- serde_json 1.0.157
```
00000000  7b 22 53 65 74 22 3a 7b  22 6b 65 79 22 3a 22 6b  |{"Set":{"key":"k|
00000010  65 79 30 22 2c 22 76 61  6c 75 65 22 3a 22 76 61  |ey0","value":"va|
00000020  6c 75 65 30 22 7d 7d 7b  22 53 65 74 22 3a 7b 22  |lue0"}}{"Set":{"|
``` 
   
- bincode 1.3.3
``` 
00000000  1e 00 00 00 00 04 00 00  00 00 00 00 00 6b 65 79  |.............key|
00000010  30 06 00 00 00 00 00 00  00 76 61 6c 75 65 30 1e  |0........value0.| 
```

- serde_cbor 0.11
```
00000000  1c a1 63 53 65 74 a2 63  6b 65 79 64 6b 65 79 30  |..cSet.ckeydkey0|
00000010  65 76 61 6c 75 65 66 76  61 6c 75 65 30 1c a1 63  |evaluefvalue0..c|
```

- postcard 1.1.3
```
00000000  0d 00 04 6b 65 79 30 06  76 61 6c 75 65 30 0d 00  |...key0.value0..|
00000010  04 6b 65 79 31 06 76 61  6c 75 65 31 0d 00 04 6b  |.key1.value1...k|
```