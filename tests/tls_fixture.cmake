# SPDX-License-Identifier: Apache-2.0
file(MAKE_DIRECTORY "${DIR}")
function(run)
  execute_process(COMMAND "${OPENSSL}" ${ARGN} WORKING_DIRECTORY "${DIR}" RESULT_VARIABLE rc OUTPUT_QUIET ERROR_QUIET)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "OpenSSL fixture generation failed: ${ARGN}")
  endif()
endfunction()
foreach(ca IN ITEMS ca other)
  run(req -x509 -newkey rsa:2048 -nodes -keyout ${ca}.key -out ${ca}.pem -days 1 -subj /CN=RinFabric-${ca} -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign)
endforeach()
foreach(role IN ITEMS client server)
  file(WRITE "${DIR}/${role}.ext" "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=${role}Auth\nsubjectAltName=DNS:${role}.rinfabric.test\n")
  run(req -new -newkey rsa:2048 -nodes -keyout ${role}.key -out ${role}.csr -subj /CN=${role})
  run(x509 -req -in ${role}.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out ${role}.pem -days 1 -extfile ${role}.ext)
endforeach()

# Peer nodes initiate AND accept TLS independently of the control role.
# Keep the role-specific control fixtures unchanged.
foreach(peer IN ITEMS peer-a peer-b)
  file(WRITE "${DIR}/${peer}.ext" "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth,serverAuth\nsubjectAltName=DNS:${peer}.rinfabric.test\n")
  run(req -new -newkey rsa:2048 -nodes -keyout ${peer}.key -out ${peer}.csr -subj /CN=${peer})
  run(x509 -req -in ${peer}.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out ${peer}.pem -days 1 -extfile ${peer}.ext)
endforeach()
