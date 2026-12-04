# SPDX-License-Identifier: Apache-2.0
file(READ "${INPUT}" ptx)
file(WRITE "${OUTPUT}" "#pragma once\nnamespace rinfabric::cuda_detail {\ninline constexpr char gdr_aead_ptx[]=R\"rfptx(${ptx})rfptx\";\n}\n")
