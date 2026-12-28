// Small session queries against the fake TWS.
#include "FakeTws.h"

#include "CurrentTimeInMillisRequest.pb.h"
#include "CurrentTimeRequest.pb.h"
#include "FamilyCodesRequest.pb.h"
#include "ManagedAccountsRequest.pb.h"
#include "SetServerLogLevelRequest.pb.h"
#include "SoftDollarTiersRequest.pb.h"
#include "UserInfoRequest.pb.h"

using namespace fake;

namespace {
    template<typename T>
    T expect(const int fd, const int msgId) {
        std::string body;
        CHECK(readFrame(fd, body));
        CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) == msgId);
        T message;
        CHECK(message.ParseFromString(body.substr(4)));
        return message;
    }

    void answersQueries() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            expect<protobuf::CurrentTimeRequest>(fd, core::kOutCurrentTime);
            protobuf::CurrentTime time;
            time.set_currenttime(1798419600);
            writeMessage(fd, core::kInCurrentTime, time);

            expect<protobuf::CurrentTimeInMillisRequest>(fd, core::kOutCurrentTimeInMillis);
            protobuf::CurrentTimeInMillis millis;
            millis.set_currenttimeinmillis(1798419600123);
            writeMessage(fd, core::kInCurrentTimeInMillis, millis);

            expect<protobuf::ManagedAccountsRequest>(fd, core::kOutManagedAccounts);
            protobuf::ManagedAccounts accounts;
            accounts.set_accountslist("DU1,DU2");
            writeMessage(fd, core::kInManagedAccounts, accounts);

            protobuf::UserInfo user;
            user.set_reqid(expect<protobuf::UserInfoRequest>(fd, core::kOutUserInfo).reqid());
            user.set_whitebrandingid("brand");
            writeMessage(fd, core::kInUserInfo, user);

            expect<protobuf::FamilyCodesRequest>(fd, core::kOutFamilyCodes);
            protobuf::FamilyCodes codes;
            codes.add_familycodes()->set_familycode("F1");
            writeMessage(fd, core::kInFamilyCodes, codes);

            protobuf::SoftDollarTiers tiers;
            tiers.set_reqid(expect<protobuf::SoftDollarTiersRequest>(fd, core::kOutSoftDollarTiers).reqid());
            tiers.add_softdollartiers()->set_name("tier");
            writeMessage(fd, core::kInSoftDollarTiers, tiers);

            protobuf::ErrorMessage error;
            error.set_id(expect<protobuf::SoftDollarTiersRequest>(fd, core::kOutSoftDollarTiers).reqid());
            error.set_errorcode(321);
            writeMessage(fd, core::kInErrorMsg, error);

            CHECK(expect<protobuf::SetServerLogLevelRequest>(fd, core::kOutSetServerLogLevel).loglevel() == 5);

            expect<protobuf::CurrentTimeRequest>(fd, core::kOutCurrentTime);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        auto &session = client.session();
        CHECK(!session.currentTime()); // not connected
        CHECK(!session.setServerLogLevel(session::ServerLogLevel::Detail));
        CHECK(client.connect(server.options()));

        const auto time = session.currentTime();
        CHECK(time && time->currenttime() == 1798419600);
        const auto millis = session.currentTimeInMillis();
        CHECK(millis && millis->currenttimeinmillis() == 1798419600123);
        const auto accounts = session.managedAccounts();
        CHECK(accounts && accounts->accountslist() == "DU1,DU2");
        const auto user = session.userInfo();
        CHECK(user && user->whitebrandingid() == "brand");
        const auto codes = session.familyCodes();
        CHECK(codes && codes->familycodes_size() == 1);
        const auto tiers = session.softDollarTiers();
        CHECK(tiers && tiers->softdollartiers_size() == 1);
        const auto refused = session.softDollarTiers();
        CHECK(!refused && refused.error().code == 321);
        CHECK(session.setServerLogLevel(session::ServerLogLevel::Detail));
        const auto dropped = session.currentTime();
        CHECK(!dropped && dropped.error().code == core::kErrNotConnected);
    }
}

int main() {
    answersQueries();
    std::cout << "all tests passed\n";
}
