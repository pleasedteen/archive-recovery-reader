#include "common.h"

namespace arc {
uint32_t Crc32::table_[256];
bool Crc32::table_built_ = false;
}
