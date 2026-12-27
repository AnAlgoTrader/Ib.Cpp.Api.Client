# Proto schemas

IBKR protobuf schema files (`.proto`) used by this project.

`Ib.Cpp.Api.Client/CMakeLists.txt` reads these files, generates C++ sources with `protoc` into the build directory, and compiles them into the `ibkr_proto` static library (`Ib.Cpp.Api.Client::proto`). The generated headers are exposed to the client library and its consumers.
