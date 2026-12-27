// News requests and subscriptions against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "CancelMarketData.pb.h"
#include "CancelNewsBulletins.pb.h"
#include "HistoricalNewsEnd.pb.h"
#include "HistoricalNewsRequest.pb.h"
#include "MarketDataRequest.pb.h"
#include "NewsArticleRequest.pb.h"
#include "NewsBulletinsRequest.pb.h"
#include "NewsProviders.pb.h"
#include "NewsProvidersRequest.pb.h"

using namespace fake;

namespace {
    // Reads one request, checks its message id and returns it decoded.
    template<typename T>
    T expect(const int fd, const int msgId) {
        std::string body;
        CHECK(readFrame(fd, body));
        CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) == msgId);
        T message;
        CHECK(message.ParseFromString(body.substr(4)));
        return message;
    }

    void sendError(const int fd, const int reqId, const int code) {
        protobuf::ErrorMessage error;
        error.set_id(reqId);
        error.set_errorcode(code);
        error.set_errormsg("test");
        writeMessage(fd, core::kInErrorMsg, error);
    }

    void answersEveryQueryType() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);

            expect<protobuf::NewsProvidersRequest>(fd, core::kOutNewsProviders);
            protobuf::NewsProviders providers;
            providers.add_newsproviders()->set_providercode("BRFG");
            writeMessage(fd, core::kInNewsProviders, providers);

            const auto headlines = expect<protobuf::HistoricalNewsRequest>(fd, core::kOutHistoricalNews);
            CHECK(headlines.conid() == 8314 && headlines.providercodes() == "BRFG+DJNL");
            protobuf::HistoricalNews item;
            item.set_reqid(headlines.reqid());
            item.set_headline("one");
            writeMessage(fd, core::kInHistoricalNews, item);
            writeMessage(fd, core::kInHistoricalNews, item);
            protobuf::HistoricalNewsEnd end;
            end.set_reqid(headlines.reqid());
            end.set_hasmore(true);
            writeMessage(fd, core::kInHistoricalNewsEnd, end);

            const auto request = expect<protobuf::NewsArticleRequest>(fd, core::kOutNewsArticle);
            protobuf::NewsArticle article;
            article.set_reqid(request.reqid());
            article.set_articletext("body");
            writeMessage(fd, core::kInNewsArticle, article);

            sendError(fd, expect<protobuf::NewsArticleRequest>(fd, core::kOutNewsArticle).reqid(), 10172);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &news = client.news();

        const auto providers = news.providers();
        CHECK(providers && providers->size() == 1);
        const auto headlines = news.headlines({.conId = 8314, .providerCodes = {"BRFG", "DJNL"}});
        CHECK(headlines && headlines->items.size() == 2 && headlines->hasMore);
        const auto article = news.article("BRFG", "BRFG$1");
        CHECK(article && article->articletext() == "body");
        const auto missing = news.article("BRFG", "BRFG$2");
        CHECK(!missing && missing.error().code == 10172);
    }

    struct Headline : news::HeadlineObserver {
        std::atomic<int> count{0}, error{0};
        void onHeadline(const protobuf::TickNews &) override { ++count; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    struct Bulletin : news::BulletinObserver {
        std::atomic<int> count{0}, error{0};
        void onBulletin(const protobuf::NewsBulletin &) override { ++count; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    void streamsUntilUnsubscribedRejectedOrDisconnected() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            const auto first = expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData);
            CHECK(first.genericticklist() == "mdoff,292:BRFG");
            sendError(fd, first.reqid(), 10167); // a warning must not end the subscription
            protobuf::TickNews tick;
            tick.set_reqid(first.reqid());
            writeMessage(fd, core::kInTickNews, tick);
            const auto cancel = expect<protobuf::CancelMarketData>(fd, core::kOutCancelMarketData);
            CHECK(cancel.reqid() == first.reqid());

            CHECK(expect<protobuf::NewsBulletinsRequest>(fd, core::kOutNewsBulletins).allmessages());
            writeMessage(fd, core::kInNewsBulletin, protobuf::NewsBulletin{});
            expect<protobuf::CancelNewsBulletins>(fd, core::kOutCancelNewsBulletins);
            cancelled = true;

            const auto second = expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData);
            CHECK(second.genericticklist() == "mdoff,292");
            sendError(fd, second.reqid(), 354);

            expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData);
            expect<protobuf::NewsBulletinsRequest>(fd, core::kOutNewsBulletins);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &news = client.news();

        const auto live = std::make_shared<Headline>();
        const auto id = news.subscribeHeadlines({}, {"BRFG"}, live);
        CHECK(id);
        CHECK(eventually([&] { return live->count == 1; }));
        news.unsubscribeHeadlines(*id);

        const auto bulletins = std::make_shared<Bulletin>();
        CHECK(news.subscribeBulletins(bulletins));
        CHECK(!news.subscribeBulletins(bulletins)); // one at a time
        CHECK(eventually([&] { return bulletins->count == 1; }));
        news.unsubscribeBulletins();
        CHECK(eventually([&] { return cancelled.load(); }));

        const auto rejected = std::make_shared<Headline>();
        CHECK(news.subscribeHeadlines({}, {}, rejected));
        CHECK(eventually([&] { return rejected->error == 354; }));

        const auto dropped = std::make_shared<Headline>();
        CHECK(news.subscribeHeadlines({}, {}, dropped));
        CHECK(news.subscribeBulletins(bulletins));
        CHECK(eventually([&] {
            return dropped->error == core::kErrNotConnected && bulletins->error == core::kErrNotConnected;
        }));
        CHECK(live->error == 0);
        CHECK(!news.subscribeHeadlines({}, {}, dropped));
    }
}

int main() {
    answersEveryQueryType();
    streamsUntilUnsubscribedRejectedOrDisconnected();
    std::cout << "all tests passed\n";
}
