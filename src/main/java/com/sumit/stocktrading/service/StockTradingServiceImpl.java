package com.sumit.stocktrading.service;

import com.javatechie.grpc.*;
import com.sumit.stocktrading.entity.Stock;
import com.sumit.stocktrading.repository.StockRepository;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@GrpcService
public class StockTradingServiceImpl extends StockTradingServiceGrpc.StockTradingServiceImplBase {



    private StockTradingServiceGrpc.StockTradingServiceStub stockTradingServiceStub;

    @Autowired
    private StockRepository stockRepository ;




    //unitary
    @Override
    public void getStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {

        Stock stock = stockRepository.findByStockSymbol(request.getStockSymbol());

        try {

            StockResponse stockResponse = StockResponse.newBuilder().setPrice(stock.getPrice()).
                    setStockSymbol(stock.getStockSymbol()).
                    setTimestamp(stock.getLastUpdated().toString()).build();

            responseObserver.onNext(stockResponse);

            responseObserver.onCompleted();
        } catch (Exception e) {

            stockTradingServiceStub.subscribeStockPrice(request, new StreamObserver<StockResponse>() {

                @Override
                public void onNext(StockResponse response) {
                    System.out.println("Stock Price Update: " + response.getStockSymbol() +
                            " Price: " + response.getPrice() + " " +
                            " Time: " + response.getTimestamp());
                }

                @Override
                public void onError(Throwable throwable) {
                    System.out.println("Error : " + throwable.getMessage());
                }

                @Override
                public void onCompleted() {
                    System.out.println("stock price stream live update completed !");
                }
            });
        }



    }


    @Override
    public void subscribeStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
        String symbol = request.getStockSymbol();

        try{
           for (int i=0 ; i <10;i++){
               StockResponse stockResponse = StockResponse.newBuilder().setPrice(new Random().nextDouble(200)).
                       setStockSymbol(symbol).
                       setTimestamp(Instant.now().toString()).build();
               responseObserver.onNext(stockResponse);
               TimeUnit.SECONDS.sleep(1);
           }
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(e);

        }

    }

    @Override
    public StreamObserver<StockOrder> liveTrading(StreamObserver<TradeStatus> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(StockOrder order) {
                System.out.println("Received order: " + order);

                String status = "EXECUTED";
                String message = "Order processed successfully";
                if (order.getQuantity() <= 0) {
                    status = "FAILED";
                    message = "Invalid quantity";
                }

                TradeStatus response = TradeStatus.newBuilder()
                        .setOrderId(order.getOrderId())
                        .setStatus(status)
                        .setMessage(message)
                        .setTimestamp(LocalDateTime.now().format(DateTimeFormatter.ISO_DATE_TIME))
                        .build();
                responseObserver.onNext(response);
            }


            @Override
            public void onError(Throwable throwable) {
                System.err.println("Error " + throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
                System.out.println("client completed");
            }
        };
    }
}
