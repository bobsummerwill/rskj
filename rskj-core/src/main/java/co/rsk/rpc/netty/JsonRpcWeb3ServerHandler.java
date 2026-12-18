/*
 * This file is part of RskJ
 * Copyright (C) 2018 RSK Labs Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

package co.rsk.rpc.netty;

import co.rsk.jsonrpc.JsonRpcError;
import co.rsk.rpc.JsonRpcMethodFilter;
import co.rsk.rpc.JsonRpcRequestValidatorInterceptor;
import co.rsk.rpc.exception.JsonRpcRequestPayloadException;
import co.rsk.rpc.exception.JsonRpcResponseLimitError;
import co.rsk.rpc.exception.JsonRpcThrowableError;
import co.rsk.util.JacksonParserUtil;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.googlecode.jsonrpc4j.*;
import io.netty.buffer.*;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.ethereum.rpc.Web3;
import org.ethereum.rpc.exception.RskErrorResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@ChannelHandler.Sharable
public class JsonRpcWeb3ServerHandler extends SimpleChannelInboundHandler<ByteBufHolder> {

    private static final Logger LOGGER = LoggerFactory.getLogger("jsonrpc");

    private final ObjectMapper mapper = new ObjectMapper();
    private final JsonNodeFactory jsonNodeFactory = JsonNodeFactory.instance;
    private final JsonRpcBasicServer jsonRpcServer;
    private final long defaultTimeout;
    private final int maxResponseSize;

    public JsonRpcWeb3ServerHandler(Web3 service, JsonRpcWeb3ServerProperties jsonRpcWeb3ServerProperties) {
        this.jsonRpcServer = new JsonRpcCustomServer(service, service.getClass(), jsonRpcWeb3ServerProperties.getRpcModules(), mapper);
        List<JsonRpcInterceptor> interceptors = new ArrayList<>();
        interceptors.add(new JsonRpcRequestValidatorInterceptor(jsonRpcWeb3ServerProperties.getMaxBatchRequestsSize()));
        jsonRpcServer.setInterceptorList(interceptors);
        jsonRpcServer.setRequestInterceptor(new JsonRpcMethodFilter(jsonRpcWeb3ServerProperties.getRpcModules()));
        jsonRpcServer.setErrorResolver(new MultipleErrorResolver(new RskErrorResolver(), AnnotationsErrorResolver.INSTANCE, DefaultErrorResolver.INSTANCE));
        this.defaultTimeout = jsonRpcWeb3ServerProperties.getRpcTimeout();
        this.maxResponseSize = jsonRpcWeb3ServerProperties.getRpcMaxResponseSize();
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBufHolder request) throws Exception {
        Web3Result result;
        try {
            result = handleRequest(request.content());
        } catch (JsonRpcRequestPayloadException e) {
            LOGGER.error("Invalid request", e);
            result = buildErrorResult(ErrorResolver.JsonError.INVALID_REQUEST.code, e.getMessage());
        } catch (StackOverflowError | StreamConstraintsException e) {
            String invalidReqMsg = "Invalid request";
            LOGGER.error(invalidReqMsg, e);
            result = buildErrorResult(ErrorResolver.JsonError.INVALID_REQUEST.code, invalidReqMsg);
        } catch (JsonRpcThrowableError e) {
            LOGGER.error(e.getMessage(), e);
            JsonRpcError error = e.getErrorResponse();
            result = buildErrorResult(error.getCode(), error.getMessage());
        } catch (Exception e) {
            String unexpectedErrorMsg = "Unexpected error";
            LOGGER.error(unexpectedErrorMsg, e);
            result = buildErrorResult(ErrorResolver.JsonError.CUSTOM_SERVER_ERROR_LOWER, unexpectedErrorMsg);
        }

        ctx.fireChannelRead(result);
    }

    private Web3Result handleRequest(ByteBuf request) throws Exception {
        ByteBuf responseContent = Unpooled.buffer();
        int responseCode;
        try (ByteBufOutputStream os = new ByteBufOutputStream(responseContent);
             ByteBufInputStream is = new ByteBufInputStream(request);
             ResponseSizeLimitContext rslCtx = ResponseSizeLimitContext.createResponseSizeContext(maxResponseSize)) {
            if (defaultTimeout <= 0) {
                responseCode = jsonRpcServer.handleRequest(is, os);
            } else {
                try (ExecTimeoutContext ignored = ExecTimeoutContext.create(defaultTimeout)) {
                    responseCode = jsonRpcServer.handleRequest(is, os);
                    ExecTimeoutContext.checkIfExpired();
                }
            }
            if (maxResponseSize > 0 && maxResponseSize < responseContent.readableBytes()) {
                throw new JsonRpcResponseLimitError(maxResponseSize);
            }
            return new Web3Result(responseContent, responseCode);
        } catch (Exception | Error e) {
            responseContent.release();
            throw e;
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOGGER.error("Unexpected exception", cause);
        ctx.close();
    }

    private Web3Result buildErrorResult(int errorCode, String errorMessage) throws JsonProcessingException {
        Map<String, JsonNode> errorProperties = new HashMap<>();
        errorProperties.put("code", jsonNodeFactory.numberNode(errorCode));
        errorProperties.put("message", jsonNodeFactory.textNode(errorMessage));
        JsonNode error = jsonNodeFactory.objectNode().set("error", jsonNodeFactory.objectNode().setAll(errorProperties));
        Object object = JacksonParserUtil.treeToValue(mapper, error, Object.class);

        return new Web3Result(Unpooled.wrappedBuffer(mapper.writeValueAsBytes(object)), errorCode);
    }
}
